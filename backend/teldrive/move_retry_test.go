package teldrive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A VFS rename whose source-parent lookup is crossed by a folder event (the
// global epoch moves) retries the lookup and moves the file once.
func TestVFSRenameRetriesNamespaceChange(t *testing.T) {
	var armed atomic.Bool
	var rootLookups, moves atomic.Int32
	bump := make(chan struct{})
	bumped := make(chan struct{})
	f, requests := b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/move") {
			moves.Add(1)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		var files []api.FileInfo
		switch r.URL.Query().Get("parentId") {
		case "":
			if armed.Load() && rootLookups.Add(1) == 1 {
				bump <- struct{}{}
				<-bumped
			}
			files = []api.FileInfo{{Id: b3Left, Name: "left", Kind: "folder"}, {Id: b3Right, Name: "right", Kind: "folder"}}
		case b3Left:
			files = []api.FileInfo{{Id: b3Resource, ParentId: b3Left, Name: "a", Kind: "file", Size: 1, ModTime: time.Unix(1, 0)}}
		}
		if name := r.URL.Query().Get("name"); name != "" {
			files = func() []api.FileInfo {
				for _, file := range files {
					if file.Name == name {
						return []api.FileInfo{file}
					}
				}
				return nil
			}()
		}
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: files})
	})
	_, stream, applied := b3StartScopes(t, f, requests)
	f.listWait = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }

	opt := vfscommon.Opt
	opt.PollInterval = 0
	v := vfs.New(t.Context(), f, &opt)
	t.Cleanup(v.Shutdown)
	_, err := v.Stat("left/a")
	require.NoError(t, err)
	_, err = v.Stat("right")
	require.NoError(t, err)
	f.dirCache.FlushDir("left")
	b3AliasAbsent(t, f, "left", b3Left)

	armed.Store(true)
	go func() {
		<-bump
		stream.send(t, b3ServerData(11, "file.created", "33333333-3333-4333-8333-000000000011", "folder", b3Right, "x", `,"after":`+b3Location(b3Right, "x")))
		<-applied
		close(bumped)
	}()
	require.NoError(t, v.Rename("left/a", "right/a"))
	assert.EqualValues(t, 1, moves.Load())
	assert.EqualValues(t, 2, rootLookups.Load())
}

// moveFenceCatalog serves /left/a and an empty /right. onList runs before
// every unnamed listing of "left".
func moveFenceCatalog(onList func()) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		query := r.URL.Query()
		files := []api.FileInfo{}
		switch query.Get("parentId") {
		case "":
			files = []api.FileInfo{{Id: b3Left, Name: "left", Kind: "folder"}, {Id: b3Right, Name: "right", Kind: "folder"}}
		case b3Left:
			if query.Get("name") == "" {
				onList()
			}
			files = []api.FileInfo{{Id: b3Resource, ParentId: b3Left, Name: "a", Kind: "file", Size: 1, ModTime: time.Unix(1, 0)}}
		}
		if name := query.Get("name"); name != "" {
			files = slices.DeleteFunc(files, func(file api.FileInfo) bool { return file.Name != name })
		}
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: files})
	}
}

// A move through a remote with another root fences the source remote's
// listing of the directory the file left.
func TestCrossFsMoveBumpsSourceFence(t *testing.T) {
	var armed atomic.Bool
	var lists atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	src, _ := b3StreamFixture(t, "", moveFenceCatalog(func() {
		if armed.Load() && lists.Add(1) == 1 {
			entered <- struct{}{}
			<-release
		}
	}))
	releaseList := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseList)
	src.listWait = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }
	dst, err := NewFs(t.Context(), "b3-loopback", "right", configmap.Simple{"api_host": src.opt.ApiHost, "api_key": b3Key})
	require.NoError(t, err)
	obj, err := src.NewObject(t.Context(), "left/a")
	require.NoError(t, err)

	armed.Store(true)
	result := make(chan error, 1)
	go func() {
		result <- src.ListP(t.Context(), "left", func(fs.DirEntries) error { return nil })
	}()
	b3Receive(t, entered)
	_, err = dst.(*Fs).Move(t.Context(), obj, "a")
	require.NoError(t, err)
	releaseList()
	require.NoError(t, b3Receive(t, result))
	assert.EqualValues(t, 2, lists.Load())
}

// A file root serves Move from another Fs value that shares the directory
// cache, so each parent is still bumped once.
func TestFileRootMoveBumpsEachParentOnce(t *testing.T) {
	host, _ := b3StreamFixture(t, "", moveFenceCatalog(func() {}))
	root, err := NewFs(t.Context(), "b3-loopback", "left/a", configmap.Simple{"api_host": host.opt.ApiHost, "api_key": b3Key})
	require.ErrorIs(t, err, fs.ErrorIsFile)
	f := root.(*Fs)
	obj, err := f.NewObject(t.Context(), "a")
	require.NoError(t, err)
	mark := f.dirCache.DirEpochMark()
	_, err = f.Features().Move(t.Context(), obj, "b")
	require.NoError(t, err)
	assert.Equal(t, mark+2, f.dirCache.DirEpochMark())
}

// Whatever the outcome of a move that reached the server, listings of both
// parents in flight on either remote restart.
func TestMoveFencesBothParentsOnBothRemotes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		codes []string // nil: no reply after the first change
		dst   string
		ok    bool
	}{
		{name: "moved", dst: "right/a", ok: true},
		{name: "timeout after apply", dst: "right/a"},
		{name: "rollback failed", dst: "right/b", codes: []string{"rename_failed", "move_failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var armed atomic.Bool
			var lists, moves atomic.Int32
			entered := make(chan struct{}, 4)
			release := make(chan struct{})
			releaseLists := sync.OnceFunc(func() { close(release) })
			catalog := moveFenceCatalog(func() {})
			src, _ := b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPatch:
					apiErrorReply(w, http.StatusConflict, "rename_failed")
				case r.Method == http.MethodPost && moves.Add(1) > 1:
					apiErrorReply(w, http.StatusConflict, "move_failed")
				case r.Method == http.MethodPost && !tc.ok && tc.codes == nil:
					_, _ = io.Copy(io.Discard, r.Body) // else a disconnect goes unnoticed
					cancel()
					<-r.Context().Done()
				default:
					query := r.URL.Query()
					if armed.Load() && query.Get("parentId") != "" && !query.Has("name") && lists.Add(1) <= 4 {
						entered <- struct{}{}
						<-release
					}
					catalog(w, r)
				}
			})
			t.Cleanup(releaseLists)
			created, err := NewFs(t.Context(), "b3-loopback", "", configmap.Simple{"api_host": src.opt.ApiHost, "api_key": b3Key})
			require.NoError(t, err)
			dst := created.(*Fs)
			obj, err := src.NewObject(t.Context(), "left/a")
			require.NoError(t, err)

			armed.Store(true)
			result := make(chan error, 4)
			var restarts [2]atomic.Int32
			for i, f := range []*Fs{src, dst} {
				f.listWait = func(ctx context.Context, _ time.Duration) bool {
					restarts[i].Add(1)
					return ctx.Err() == nil
				}
				for _, dir := range []string{"left", "right"} {
					_, err := f.dirCache.FindDir(t.Context(), dir, false)
					require.NoError(t, err)
					go func() {
						result <- f.ListP(t.Context(), dir, func(fs.DirEntries) error { return nil })
					}()
				}
			}
			for range 4 {
				b3Receive(t, entered)
			}
			_, err = dst.Move(ctx, obj, tc.dst)
			switch {
			case tc.ok:
				require.NoError(t, err)
			case tc.codes == nil:
				require.ErrorIs(t, err, context.Canceled)
			default:
				assert.Equal(t, tc.codes, apiErrorCodes(err))
			}
			releaseLists()
			for range 4 {
				require.NoError(t, b3Receive(t, result))
			}
			assert.EqualValues(t, 2, restarts[0].Load(), "source remote")
			assert.EqualValues(t, 2, restarts[1].Load(), "destination remote")
		})
	}
}
