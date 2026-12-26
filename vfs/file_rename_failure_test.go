package vfs

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A file which is only in the cache and cannot be renamed there keeps its old
// name in the mount and on the remote.
func TestRenameCacheFailureKeepsOldName(t *testing.T) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(time.Hour)
	r, v := newTestVFSOpt(t, &opt)
	writeString(t, v, "old", "data")
	blocks := filepath.Join(v.cache.Stats()["path"].(string), "new", "blocks")
	require.NoError(t, os.MkdirAll(blocks, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(blocks, "file"), nil, 0o600))
	require.Error(t, v.Rename("old", "new"))

	node, err := v.Stat("old")
	require.NoError(t, err)
	assert.Equal(t, "old", node.Path())
	_, err = v.Stat("new")
	require.ErrorIs(t, err, ENOENT)
	got, err := v.ReadFile("old")
	require.NoError(t, err)
	assert.Equal(t, "data", string(got))
	_, err = r.Fremote.NewObject(context.Background(), "new")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	require.NoError(t, v.Remove("old")) // the cleanup would wait for its upload
}

// The same if the remote refuses the move.
func TestRenameRemoteFailureKeepsOldName(t *testing.T) {
	r := fstest.NewRun(t)
	r.WriteObject(context.Background(), "old", "data", time.Now())
	features := *r.Fremote.Features()
	features.Move = func(context.Context, fs.Object, string) (fs.Object, error) { return nil, errors.New("refused") }
	features.Copy = nil
	v := New(context.Background(), &refusingFs{r.Fremote, &features}, nil)
	defer cleanupVFS(t, v)
	require.ErrorContains(t, v.Rename("old", "new"), "refused")
	node, err := v.Stat("old")
	require.NoError(t, err)
	assert.Equal(t, "old", node.Path())
	assert.Equal(t, "old", node.Name())
}

type refusingFs struct {
	fs.Fs
	features *fs.Features
}

func (f *refusingFs) Features() *fs.Features { return f.features }

// changeEnd changes the end of a file with ten bytes, which stays in the cache.
func changeEnd(t *testing.T, v *VFS, name string) {
	h, err := v.OpenFile(name, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = h.WriteAt([]byte("new"), 7)
	require.NoError(t, err)
	require.NoError(t, h.Close())
}

// blockName puts something in the way of a file in the cache or, with a name in a
// folder, of that folder.
func blockName(t *testing.T, v *VFS, name string) (unblock func()) {
	osPath := v.cache.Stats()["path"].(string)
	if dir := path.Dir(name); dir != "." {
		require.NoError(t, os.RemoveAll(filepath.Join(osPath, dir)))
		require.NoError(t, os.WriteFile(filepath.Join(osPath, dir), nil, 0o600))
		return func() { require.NoError(t, os.Remove(filepath.Join(osPath, dir))) }
	}
	require.NoError(t, os.RemoveAll(filepath.Join(osPath, name)))
	require.NoError(t, os.MkdirAll(filepath.Join(osPath, name), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(osPath, name, "blocks"), nil, 0o600))
	return func() { require.NoError(t, os.RemoveAll(filepath.Join(osPath, name))) }
}

// A file with changes whose name in the cache can't change stays as it is, also on
// the remote.
func TestRenameChangedBlockedInCache(t *testing.T) {
	for _, name := range []string{"new", "dir/new"} {
		t.Run(name, func(t *testing.T) {
			r, _, v := newHookVFS(t)
			putRemote(t, r, "old", "0123456789")
			putRemote(t, r, "dir/other", "other")
			changeEnd(t, v, "old")
			unblock := blockName(t, v, name)
			require.Error(t, v.Rename("old", name))
			view, remote := map[string]string{"dir/other": "other", "old": "0123456new"}, map[string]string{"dir/other": "other", "old": "0123456789"}
			unblock()
			gotView, gotRemote := everyFile(t, v)
			assert.Equal(t, view, gotView)
			assert.Equal(t, remote, gotRemote)
		})
	}
}

// The same if that shows only after the file has moved on the remote. The program
// gets an error, the changes keep the old name, and it can try again.
func TestRenameChangedFailsInCacheAfterMove(t *testing.T) {
	for _, name := range []string{"new", "dir/new"} {
		for _, then := range []string{"rename", "upload", "write"} {
			t.Run(name+" "+then, func(t *testing.T) {
				r, f, v := newHookVFS(t)
				putRemote(t, r, "old", "0123456789")
				putRemote(t, r, "dir/other", "other")
				putRemote(t, r, name, "replaced")
				if name != "new" { // an open replaced file goes aside, and what is in the way with it
					_, err := v.ReadFile(name)
					require.NoError(t, err)
				}
				changeEnd(t, v, "old")
				h, err := v.OpenFile("old", os.O_RDWR, 0)
				require.NoError(t, err)
				var unblock func()
				f.hook = func(ctx context.Context, op, remote string) error {
					if op == "moved" && unblock == nil {
						unblock = blockName(t, v, name)
					}
					return nil
				}
				require.Error(t, v.Rename("old", name))
				require.NotNil(t, unblock)
				unblock()

				want := map[string]string{"dir/other": "other", "old": "0123456new", name: "0123456789"}
				if then == "write" {
					_, err = h.WriteAt([]byte("NEW"), 0)
					require.NoError(t, err)
					want["old"] = "NEW3456new"
				}
				require.NoError(t, h.Close())
				view, _ := everyFile(t, v)
				assert.Equal(t, want, view)
				if then == "rename" {
					require.NoError(t, v.Rename("old", name))
					want[name] = want["old"]
					delete(want, "old")
				}
				uploadNow(t, v)
				view, remote := everyFile(t, v)
				assert.Equal(t, want, view)
				assert.Equal(t, want, remote)
			})
		}
	}
}

// The changes can not be uploaded under the old name between the failure in the
// cache and the end of the rename. The program would not get the error, and the new
// name has the version before them.
func TestRenameFailsInCacheBeforeUpload(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "old", "0123456789")
	putRemote(t, r, "dir/new", "replaced")
	changeEnd(t, v, "old")
	h, err := v.Open("dir/new")
	require.NoError(t, err)
	item := v.cache.DirtyItem("old")
	reading, renaming := make(chan struct{}), make(chan struct{})
	var first sync.Once
	unblock := func() {}
	f.hook = func(ctx context.Context, op, remote string) error {
		switch op + " " + remote {
		case "open dir/new": // the rename waits for it after the failure
			first.Do(func() {
				close(reading)
				<-renaming
				for end := time.Now().Add(time.Second); item.IsDirty() && time.Now().Before(end); time.Sleep(time.Millisecond) {
					for _, queued := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
						_ = v.cache.QueueSetExpiry(queued.ID, time.Now(), 0)
					}
				}
			})
		case "moved dir/new":
			unblock = blockName(t, v, "dir/new")
			close(renaming)
		}
		return nil
	}
	var read sync.WaitGroup
	read.Go(func() { _, _ = h.Read(make([]byte, 1)) })
	<-reading
	require.Error(t, v.Rename("old", "dir/new"))
	assert.True(t, item.IsDirty())
	unblock()
	read.Wait()
	require.NoError(t, h.Close())
	want := map[string]string{"old": "0123456new", "dir/new": "0123456789"}
	uploadNow(t, v)
	view, remote := everyFile(t, v)
	assert.Equal(t, want, view)
	assert.Equal(t, want, remote)
}
