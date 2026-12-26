package vfs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// pagedListing is a mount with the folders p/a, p/a-ish and other, where p/a
// is served as three pages of one file each. Every page of p/a waits until the
// event that change returns for it, if any, was applied to the VFS.
type pagedListing struct {
	v        *VFS
	requests atomic.Int32
	waits    []time.Duration
}

func newPagedListing(t *testing.T, change func(position int) string) *pagedListing {
	t.Helper()
	const pID = b3Mount
	page := make(chan chan struct{})
	l := new(pagedListing)
	f, streams := b3VFSBackend(t, "", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		reply := api.ReadMetadataResponse{Files: []api.FileInfo{}}
		switch q.Get("parentId") {
		case "":
			reply.Files = []api.FileInfo{b3VFSRow(pID, "", "p", "folder"), b3VFSRow(b3Other, "", "other", "folder")}
		case pID:
			reply.Files = []api.FileInfo{b3VFSRow(b3A, pID, "a", "folder"), b3VFSRow(b3Aside, pID, "a-ish", "folder")}
		case b3A:
			l.requests.Add(1)
			number, _ := strconv.Atoi(q.Get("cursor"))
			applied := make(chan struct{})
			select {
			case page <- applied:
				<-applied
			case <-r.Context().Done():
				return
			}
			reply.Files = []api.FileInfo{b3VFSRow(fmt.Sprintf("00000000-0000-4000-8000-0000000001%02d", number), b3A, fmt.Sprintf("file%d", number), "file")}
			if number < 2 {
				reply.NextCursor = strconv.Itoa(number + 1)
			}
		}
		if name := q.Get("name"); name != "" {
			var found []api.FileInfo
			for _, row := range reply.Files {
				if row.Name == name {
					found = append(found, row)
				}
			}
			reply.Files = found
		}
		_ = json.NewEncoder(w).Encode(reply)
	})
	l.v = b3VFSNew(t, f, vfscommon.CacheModeOff)
	l.v.dirReadWait = func(d time.Duration) { l.waits = append(l.waits, d) }
	s := b3VFSStart(t, streams)
	s.send(t, b3VFSReady("replay", 10))
	b3VFSID(t, l.v, "p/a", b3A)
	b3VFSID(t, l.v, "other", b3Other)
	stop, stopped := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(stop); <-stopped })
	go func() {
		defer close(stopped)
		for position := 11; ; position++ {
			select {
			case applied := <-page:
				if frame := change(position); frame != "" {
					s = b3VFSApply(t, s, streams, position, frame)
					s.send(t, b3VFSReady("replay", position))
				}
				close(applied)
			case <-stop:
				return
			}
		}
	}()
	return l
}

func b3VFSResource(position int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", 1000+position)
}

// A listing of three pages is read once however often the rest of the drive
// changes during it.
func TestDirReadSurvivesChangesElsewhere(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(position int) string
	}{
		{"file uploaded to another folder", func(n int) string {
			return b3VFSChange(n, "file.created", b3VFSResource(n), "file", "", b3VFSLocation(b3Other, fmt.Sprint("new", n)))
		}},
		{"folder created in another folder", func(n int) string {
			return b3VFSChange(n, "file.created", b3VFSResource(n), "folder", "", b3VFSLocation(b3Other, fmt.Sprint("new", n)))
		}},
		{"file uploaded next to the folder", func(n int) string {
			return b3VFSChange(n, "file.created", b3VFSResource(n), "file", "", b3VFSLocation(b3Mount, fmt.Sprint("new", n)))
		}},
		{"sibling folder with the same prefix renamed", func(n int) string {
			return b3VFSChange(n, "file.updated", b3Aside, "folder", b3VFSLocation(b3Mount, "a-ish"), b3VFSLocation(b3Mount, "a-ish"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newPagedListing(t, tc.change)
			items, err := l.v.ReadDir("p/a")
			t.Logf("listing requests: %d", l.requests.Load())
			require.NoError(t, err)
			require.Len(t, items, 3)
			require.EqualValues(t, 3, l.requests.Load())
			require.Empty(t, l.waits)
		})
	}
}

// A second reader joins a listing that only unrelated changes crossed.
func TestDirReadJoinsAfterUnrelatedChange(t *testing.T) {
	var l *pagedListing
	joined := make(chan error, 1)
	l = newPagedListing(t, func(n int) string {
		if n == 12 {
			return b3VFSChange(n, "file.created", b3Ghost, "file", "", b3VFSLocation(b3Other, "new"))
		}
		if n == 13 {
			go func() {
				_, err := l.v.ReadDir("p/a")
				joined <- err
			}()
			time.Sleep(100 * time.Millisecond) // let it reach the listing
		}
		return ""
	})
	_, err := l.v.ReadDir("p/a")
	require.NoError(t, err)
	require.NoError(t, b3VFSReceive(t, joined))
	require.EqualValues(t, 3, l.requests.Load())
}

// One change that covers the folder during the last page makes the listing
// start again: in the backend, which knows the folder by its ID, and then in
// the VFS, whose read began before the change. An unknown scope restarts only
// the VFS.
func TestDirReadRestartsOnChangeOfFolder(t *testing.T) {
	for _, tc := range []struct{ name, frame string }{
		{"file uploaded to the folder", b3VFSChange(13, "file.created", b3Ghost, "file", "", b3VFSLocation(b3A, "new"))},
		{"folder created in the folder", b3VFSChange(13, "file.created", b3Ghost, "folder", "", b3VFSLocation(b3A, "new"))},
		{"file moved out of the folder", b3VFSChange(13, "file.updated", b3Ghost, "file", b3VFSLocation(b3A, "old"), b3VFSLocation(b3Other, "old"))},
		{"file moved into the folder", b3VFSChange(13, "file.updated", b3Ghost, "file", b3VFSLocation(b3Other, "old"), b3VFSLocation(b3A, "old"))},
		{"folder trashed", b3VFSChange(13, "file.trashed", b3A, "folder", b3VFSLocation(b3Mount, "a"), b3VFSLocation(b3Mount, "a"))},
		{"parent moved", b3VFSChange(13, "file.updated", b3Mount, "folder", b3VFSLocation("", "p"), b3VFSLocation(b3Other, "p"))},
		{"scope unknown", b3VFSChange(13, "file.created", b3Ghost, "file", "", b3VFSLocation(b3Child, "new"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newPagedListing(t, func(position int) string {
				if position == 13 {
					return tc.frame
				}
				return ""
			})
			items, err := l.v.ReadDir("p/a")
			require.NoError(t, err)
			require.Len(t, items, 3)
			want := 9
			if tc.name == "scope unknown" {
				want = 6
			}
			require.EqualValues(t, want, l.requests.Load())
		})
	}
}

// Changes that cover the folder on every attempt end in an error after a
// bounded number of attempts with a growing delay, and never in a listing.
func TestDirReadBoundedUnderEvents(t *testing.T) {
	for _, tc := range []struct {
		name, parent string
		requests     int32
	}{
		{"file uploads to the folder", b3A, 6}, // every attempt stops after its first page, two in the backend for each here
		{"scope unknown", b3Child, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newPagedListing(t, func(n int) string {
				return b3VFSChange(n, "file.created", b3VFSResource(n), "file", "", b3VFSLocation(tc.parent, fmt.Sprint("new", n)))
			})
			items, err := l.v.ReadDir("p/a")
			require.Error(t, err)
			require.True(t, dirReadInvalidated(err), err)
			require.Nil(t, items)
			require.EqualValues(t, tc.requests, l.requests.Load())
			require.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, l.waits)
		})
	}
}

// A shutdown during the delay ends the read at once with an error.
func TestDirReadRetryCancelled(t *testing.T) {
	l := newPagedListing(t, func(n int) string {
		return b3VFSChange(n, "file.created", b3VFSResource(n), "file", "", b3VFSLocation(b3Child, "new"))
	})
	l.v.dirReadWait = func(time.Duration) { l.v.cancel() }
	_, err := l.v.ReadDir("p/a")
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 3, l.requests.Load())
}

// The folder was replaced and no event arrived yet.
func TestDirReadFollowsReplacedFolder(t *testing.T) {
	c := new(b3VFSCatalog)
	c.replace(b3VFSRow(b3A, "", "a", "folder"), b3VFSRow(b3OldA, b3A, "old", "file"))
	f, streams := b3VFSBackend(t, "", c.serve)
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	s := b3VFSStart(t, streams)
	s.send(t, b3VFSReady("replay", 10))
	b3VFSID(t, v, "a", b3A)
	c.replace(b3VFSRow(b3B, "", "a", "folder"), b3VFSRow(b3NewA, b3B, "new", "file"))
	c.fail(b3A, http.StatusNotFound)
	items, err := v.ReadDir("a")
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "new", items[0].Name())
}

func TestDirNamespaceCrossed(t *testing.T) {
	n := &dirNamespace{listed: make(map[string]uint64)}
	for _, tc := range []struct {
		scope         fs.ChangeScope
		crossed, kept []string
	}{
		{fs.ChangeScope{}, nil, []string{"", "a"}},
		{fs.ChangeScope{All: true}, []string{"", "a", "a/b"}, nil},
		{fs.ChangeScope{Parents: []string{""}}, []string{""}, []string{"a", "a/b"}},
		{fs.ChangeScope{Parents: []string{"a"}}, []string{"a"}, []string{"", "a/b", "ab"}},
		{fs.ChangeScope{Subtrees: []string{"a"}}, []string{"a", "a/b", "a/b/c"}, []string{"", "ab", "b"}},
		{fs.ChangeScope{Subtrees: []string{""}}, []string{"", "a", "a/b"}, nil},
	} {
		epoch := n.epoch
		require.NoError(t, n.invalidate(tc.scope))
		for _, dir := range tc.crossed {
			require.True(t, n._crossed(dir, epoch), "%+v %q", tc.scope, dir)
			require.False(t, n._crossed(dir, n.epoch), "%+v %q after the event", tc.scope, dir)
		}
		for _, dir := range tc.kept {
			require.False(t, n._crossed(dir, epoch), "%+v %q", tc.scope, dir)
		}
	}

	// Forgetting old changes never lets a read miss one.
	epoch := n.epoch
	require.NoError(t, n.invalidate(fs.ChangeScope{Parents: []string{"a"}}))
	for i := range 2 * dirChangeLimit {
		require.NoError(t, n.invalidate(fs.ChangeScope{Parents: []string{strconv.Itoa(i)}}))
		require.LessOrEqual(t, len(n.changed), dirChangeLimit)
		require.True(t, n._crossed("a", epoch))
	}
}

// Once the root was listed, a missing root is an error, never an empty folder.
func TestKnownRootIsNotEmptyAfterError(t *testing.T) {
	for _, tc := range []struct {
		name, root, parent string
		refresh            bool
	}{{"account root", "", "", false}, {"folder", "a", b3A, false}, {"known from a tree read", "a", b3A, true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := new(b3VFSCatalog)
			c.replace(b3VFSNestedRows(false)...)
			f, _ := b3VFSBackend(t, tc.root, c.serve)
			v := b3VFSNew(t, f, vfscommon.CacheModeOff)
			v.dirReadWait = func(time.Duration) {}
			if tc.refresh {
				require.NoError(t, v.root.readDirTree())
			} else {
				items, err := v.ReadDir("")
				require.NoError(t, err)
				require.NotEmpty(t, items)
			}
			var logged bytes.Buffer
			fs.SetLogger(slog.NewTextHandler(&logged, nil))
			t.Cleanup(func() { fs.SetLogger(slog.Default().Handler()) })
			if tc.root != "" {
				c.replace(b3VFSRow(b3Other, "", "other", "folder"))
			}
			c.fail(tc.parent, http.StatusNotFound)
			v.FlushDirCache()
			for range 2 {
				_, err := v.ReadDir("")
				require.ErrorIs(t, err, errRootMissing)
				require.NotErrorIs(t, err, fs.ErrorDirNotFound)
				_, err = v.Stat("a/old-a")
				require.ErrorIs(t, err, errRootMissing)
				require.NotErrorIs(t, err, ENOENT)
			}
			fs.SetLogger(slog.Default().Handler())
			require.Equal(t, 1, strings.Count(logged.String(), "Dir.ReadDir failed: root folder of the mount is missing on the server"))
			c.replace(b3VFSNestedRows(false)...)
			c.fail(tc.parent, http.StatusForbidden)
			_, err := v.ReadDir("")
			require.ErrorIs(t, err, fs.ErrorPermissionDenied)
			c.fail("", 0)
			items, err := v.ReadDir("")
			require.NoError(t, err)
			require.NotEmpty(t, items)
		})
	}
}

// A root that was never there, or that the mount removed, is empty, and can be
// written to.
func TestMissingRootIsEmpty(t *testing.T) {
	for _, removed := range []bool{false, true} {
		t.Run(fmt.Sprint("removed ", removed), func(t *testing.T) {
			var mu sync.Mutex
			var rows []api.FileInfo
			if removed {
				rows = []api.FileInfo{b3VFSRow(b3A, "", "a", "folder"), b3VFSRow(b3B, b3A, "b", "folder")}
			}
			created := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				missing := func() {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"not found"}}`))
				}
				known := func(id string) bool {
					return id == "" || slices.ContainsFunc(rows, func(row api.FileInfo) bool { return row.Id == id })
				}
				switch {
				case r.URL.Path == "/api/v1/me":
					_, _ = w.Write([]byte(`{"userId":1}`))
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
					q := r.URL.Query()
					if !known(q.Get("parentId")) {
						missing()
						return
					}
					reply := api.ReadMetadataResponse{Files: []api.FileInfo{}}
					for _, row := range rows {
						if row.ParentId == q.Get("parentId") && (q.Get("name") == "" || q.Get("name") == row.Name) {
							reply.Files = append(reply.Files, row)
						}
					}
					_ = json.NewEncoder(w).Encode(reply)
				case r.Method == http.MethodDelete:
					rows = slices.DeleteFunc(rows, func(row api.FileInfo) bool { return strings.HasSuffix(r.URL.Path, row.Id) })
					w.WriteHeader(http.StatusNoContent)
				case r.Method == http.MethodPost:
					var body api.FolderCreateRequest
					_ = json.NewDecoder(r.Body).Decode(&body)
					if !known(body.ParentId) {
						missing()
						return
					}
					created++
					row := b3VFSRow(b3VFSResource(created), body.ParentId, body.Name, "folder")
					rows = append(rows, row)
					_ = json.NewEncoder(w).Encode(row)
				default:
					missing()
				}
			}))
			t.Cleanup(server.Close)
			ctx, ci := fs.AddConfig(t.Context())
			ci.LowLevelRetries = 2
			f, err := teldrive.NewFs(ctx, server.Listener.Addr().String(), "a", configmap.Simple{"api_host": server.URL, "api_key": "vfs-fixture-key"})
			require.NoError(t, err)
			v := b3VFSNew(t, f, vfscommon.CacheModeOff)
			v.dirReadWait = func(time.Duration) {}
			if removed {
				items, err := v.ReadDir("")
				require.NoError(t, err)
				require.Len(t, items, 1)
				require.NoError(t, v.root.RemoveAll())
				v.FlushDirCache()
			}
			items, err := v.ReadDir("")
			require.NoError(t, err)
			require.Empty(t, items)
			require.NoError(t, v.Mkdir("new", 0o777))
			v.FlushDirCache()
			items, err = v.ReadDir("")
			require.NoError(t, err)
			require.Len(t, items, 1)
		})
	}
}

// vanishingFs is a remote without real folders, whose root goes missing with
// its last file.
type vanishingFs struct {
	fs.Fs
	missing bool
}

func (f *vanishingFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if f.missing {
		return nil, fs.ErrorDirNotFound
	}
	return f.Fs.List(ctx, dir)
}

func TestVanishedRootWithoutFoldersIsEmpty(t *testing.T) {
	base, err := mockfs.NewFs(t.Context(), "vanishing", "", nil)
	require.NoError(t, err)
	f := &vanishingFs{Fs: base}
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	_, err = v.ReadDir("")
	require.NoError(t, err)
	f.missing = true
	v.FlushDirCache()
	items, err := v.ReadDir("")
	require.NoError(t, err)
	require.Empty(t, items)
}

// A write-back that comes due while the root is missing on the server neither
// creates the root again nor loses the file.
func TestWritebackDoesNotRecreateMissingRoot(t *testing.T) {
	var missing atomic.Bool
	var folders atomic.Int32
	attempts := make(chan string, 100)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		reply := api.ReadMetadataResponse{Files: []api.FileInfo{}}
		switch {
		case r.URL.Path == "/api/v1/me":
			_, _ = w.Write([]byte(`{"userId":1}`))
			return
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files" && q.Get("parentId") == "":
			if !missing.Load() {
				reply.Files = []api.FileInfo{b3VFSRow(b3A, "", "a", "folder")}
			}
			_ = json.NewEncoder(w).Encode(reply)
			return
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files" && !missing.Load():
			_ = json.NewEncoder(w).Encode(reply)
			return
		case r.URL.Path == "/api/v1/folders":
			folders.Add(1)
		case q.Get("name") == "new":
			attempts <- q.Get("parentId")
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"not found"}}`))
	}))
	t.Cleanup(server.Close)
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 2
	f, err := teldrive.NewFs(ctx, server.Listener.Addr().String(), "a", configmap.Simple{"api_host": server.URL, "api_key": "vfs-fixture-key"})
	require.NoError(t, err)
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(10 * time.Millisecond)
	v := New(ctx, f, &opt)
	t.Cleanup(v.Shutdown)
	v.dirReadWait = func(time.Duration) {}
	_, err = v.ReadDir("")
	require.NoError(t, err)
	fd, err := v.Create("new")
	require.NoError(t, err)
	_, err = fd.WriteString("data")
	require.NoError(t, err)
	missing.Store(true)
	v.root.mu.Lock()
	v.root.read = time.Time{}
	v.root.mu.Unlock()
	_, err = v.ReadDir("")
	require.ErrorIs(t, err, errRootMissing)
	require.NoError(t, fd.Close())
	// The second attempt starts only after the first failed.
	for range 2 {
		require.Equal(t, b3A, b3VFSReceive(t, attempts))
	}
	require.Zero(t, folders.Load())
	require.NotNil(t, v.cache.DirtyItem("new"))
}
