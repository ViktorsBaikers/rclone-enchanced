package teldrive

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A folder event restarts a listing only if it changes the listed folder.
func TestListPFolderEvents(t *testing.T) {
	same := func(parent, name string) (string, string) { return b3Location(parent, name), b3Location(parent, name) }
	leftNow, leftSame := same("", "left")
	for _, tc := range []struct {
		name, event, resource, before, after string
		calls                                int32
	}{
		{"created elsewhere", "file.created", b3Child, "", b3Location(b3Right, "new"), 1},
		{"moved elsewhere", "file.updated", b3Child, b3Location(b3Right, "old"), b3Location("", "new"), 1},
		{"unknown parent", "file.created", b3Child, "", b3Location(b3Mount, "new"), 2},
		{"created in the folder", "file.created", b3Child, "", b3Location(b3Left, "new"), 2},
		{"moved out of the folder", "file.updated", b3Child, b3Location(b3Left, "old"), b3Location(b3Right, "old"), 2},
		{"moved into the folder", "file.updated", b3Child, b3Location(b3Right, "old"), b3Location(b3Left, "old"), 2},
		{"folder itself", "file.updated", b3Left, leftNow, leftSame, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			var calls atomic.Int32
			f, requests := b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("parentId") == "" {
					b3Folder(w, b3Left, "", "left")
					return
				}
				if calls.Add(1) == 1 {
					entered <- struct{}{}
					<-release
				}
				b3Folder(w, b3Resource, b3Left, "one")
			})
			_, stream, applied := b3StartScopes(t, f, requests)
			f.dirCache.Put("left", b3Left)
			f.dirCache.Put("right", b3Right)
			f.listWait = noWait
			var got []string
			result := make(chan error, 1)
			go func() {
				result <- f.ListP(t.Context(), "left", collectRemotes(&got))
			}()
			b3Receive(t, entered)
			payload := `"kind":"folder","after":` + tc.after
			if tc.before != "" {
				payload += `,"before":` + tc.before
			}
			stream.send(t, b3Data(11, tc.event, tc.resource, payload))
			b3Receive(t, applied)
			close(release)
			require.NoError(t, b3Receive(t, result))
			assert.Equal(t, []string{"left/one"}, got)
			assert.Equal(t, tc.calls, calls.Load())
			id, ok := f.dirCache.Get("left/one")
			assert.True(t, ok)
			assert.Equal(t, b3Resource, id)
		})
	}
}

// staleTree serves the active folders and files of rows by parent and answers
// 404 for every other parent, as the server does.
type staleTree struct {
	mu       sync.Mutex
	rows     []api.FileInfo
	requests []string
}

func (s *staleTree) set(rows ...api.FileInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows, s.requests = rows, nil
}

func (s *staleTree) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	parent, name := r.URL.Query().Get("parentId"), r.URL.Query().Get("name")
	kind := "list "
	if name != "" {
		kind = "find "
	}
	s.requests = append(s.requests, kind+parent)
	known := parent == ""
	var reply api.ReadMetadataResponse
	for _, row := range s.rows {
		known = known || row.Id == parent
		if row.ParentId == parent && (name == "" || row.Name == name) {
			reply.Files = append(reply.Files, row)
		}
	}
	if !known {
		apiErrorReply(w, http.StatusNotFound, "not_found")
		return
	}
	_ = json.NewEncoder(w).Encode(reply)
}

// The path of the listed folder leads to another folder, or nowhere, and no
// event arrived yet.
func TestListPResolvesStalePath(t *testing.T) {
	folder := func(id, parent, name string) api.FileInfo {
		return api.FileInfo{Id: id, ParentId: parent, Name: name, Kind: "folder"}
	}
	file := func(parent string) api.FileInfo {
		return api.FileInfo{Id: b3Resource, ParentId: parent, Name: "new", Kind: "file"}
	}
	const newTop, newSub = b3Right, b3Mount
	for _, tc := range []struct {
		name     string
		rows     []api.FileInfo
		uncached bool // top/sub was never resolved, only top
		want     []string
		requests []string
	}{
		{"folder replaced", []api.FileInfo{folder(b3Left, "", "top"), folder(newSub, b3Left, "sub"), file(newSub)}, false,
			[]string{"top/sub/new"}, []string{"list " + b3Child, "find ", "find " + b3Left, "list " + newSub}},
		{"parent replaced", []api.FileInfo{folder(newTop, "", "top"), folder(newSub, newTop, "sub"), file(newSub)}, false,
			[]string{"top/sub/new"}, []string{"list " + b3Child, "find ", "find " + newTop, "list " + newSub}},
		{"parent replaced, folder unknown", []api.FileInfo{folder(newTop, "", "top"), folder(newSub, newTop, "sub"), file(newSub)}, true,
			[]string{"top/sub/new"}, []string{"find " + b3Left, "find ", "find " + newTop, "list " + newSub}},
		{"parent moved and replaced, folder unknown", []api.FileInfo{folder(b3Left, "", "moved"), folder(newTop, "", "top"), folder(newSub, newTop, "sub"), file(newSub)}, true,
			[]string{"top/sub/new"}, []string{"find " + b3Left, "find ", "find " + newTop, "list " + newSub}},
		{"folder deleted", []api.FileInfo{folder(b3Left, "", "top")}, false,
			nil, []string{"list " + b3Child, "find ", "find " + b3Left}},
		{"parent deleted", nil, false,
			nil, []string{"list " + b3Child, "find "}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tree := new(staleTree)
			f, _ := b3StreamFixture(t, "", tree.serve)
			waits := 0
			f.listWait = countWaits(&waits)
			f.dirCache.Put("top", b3Left)
			if !tc.uncached {
				f.dirCache.Put("top/sub", b3Child)
				f.dirCache.Put("top/sub/below", b3Key)
			}
			tree.set(tc.rows...)
			var got []string
			err := f.ListP(t.Context(), "top/sub", collectRemotes(&got))
			if tc.want == nil {
				require.ErrorIs(t, err, fs.ErrorDirNotFound)
				_, ok := f.dirCache.Get("top/sub")
				assert.False(t, ok, "stale alias")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.requests, tree.requests)
			assert.Zero(t, waits)
			_, ok := f.dirCache.Get("top/sub/below")
			assert.False(t, ok, "alias below a stale folder")
		})
	}
}

// A folder that turns out to be deleted does not disturb a listing elsewhere.
func TestMissingFolderKeepsOtherListing(t *testing.T) {
	f, _, _, first, second := listRestartFixture(t, func(f *Fs, _ *http.Request, page, call int32) {
		if page == 2 && call == 1 {
			f.dirCache.FlushDir("right")
		}
	})
	require.NoError(t, f.ListP(t.Context(), "left", collectRemotes(new([]string))))
	assert.EqualValues(t, 1, first.Load())
	assert.EqualValues(t, 1, second.Load())
}

// A lookup crossed by an event is not proof that the folder is gone.
func TestListPStalePathCrossedByEvent(t *testing.T) {
	tree := new(staleTree)
	var once sync.Once
	var f *Fs
	f, _ = b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
		if f != nil && r.URL.Query().Get("name") != "" {
			crossed := false
			once.Do(func() {
				crossed = true
				tree.serve(w, r)
				tree.set(api.FileInfo{Id: b3Right, Name: "top", Kind: "folder"}, api.FileInfo{Id: b3Resource, ParentId: b3Right, Name: "new", Kind: "file"})
				f.dirCache.InvalidateNamespace(nil)
			})
			if crossed {
				return
			}
		}
		tree.serve(w, r)
	})
	f.listWait = noWait
	f.dirCache.Put("top", b3Left)
	var got []string
	require.NoError(t, f.ListP(t.Context(), "top", collectRemotes(&got)))
	assert.Equal(t, []string{"top/new"}, got)
}

// Items of a recursive listing whose parent is missing are counted in the log,
// without their names.
func TestListRLogsOrphans(t *testing.T) {
	f, _ := b3StreamFixture(t, "", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{
			{Id: b3Child, ParentId: b3Left, Name: "kept", Kind: "file"},
			{Id: b3Resource, ParentId: b3Mount, Name: "secret-one", Kind: "file"},
			{Id: b3Right, ParentId: b3Mount, Name: "secret-two", Kind: "folder"},
			{Id: "third", ParentId: b3Right, Name: "secret-three", Kind: "file"},
		}})
	})
	f.dirCache.Put("left", b3Left)
	sink := &b4LogCapture{}
	previous := slog.Default().Handler()
	fs.SetLogger(sink)
	t.Cleanup(func() { fs.SetLogger(previous) })
	var got []string
	require.NoError(t, f.ListR(t.Context(), "left", collectRemotes(&got)))
	assert.Equal(t, []string{"left/kept"}, got)
	logged := strings.Join(sink.messages(), "\n")
	assert.Contains(t, logged, "skipped 3 items")
	for _, private := range []string{"secret", "left", "kept", b3Mount} {
		assert.NotContains(t, logged, private)
	}
}

func collectRemotes(got *[]string) fs.ListRCallback {
	return func(entries fs.DirEntries) error {
		for _, entry := range entries {
			*got = append(*got, entry.Remote())
		}
		return nil
	}
}

func noWait(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }

func countWaits(n *int) func(context.Context, time.Duration) bool {
	return func(ctx context.Context, _ time.Duration) bool { *n++; return ctx.Err() == nil }
}
