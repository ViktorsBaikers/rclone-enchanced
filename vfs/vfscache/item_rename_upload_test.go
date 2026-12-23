package vfscache

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newWrappedCache builds a cache in its own temporary cache directory over a
// wrapper of the test remote.
func newWrappedCache(t *testing.T, wrap func(fs.Fs) fs.Fs, writeBack time.Duration) (*fstest.Run, *Cache) {
	r := fstest.NewRun(t)
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	opt := vfscommon.Opt
	opt.CachePollInterval, opt.HandleCaching = 0, 0
	opt.WriteBack = fs.Duration(writeBack)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	avInfos.reset()
	c, err := New(ctx, wrap(r.Fremote), &opt, addVirtual)
	require.NoError(t, err)
	c.syncDelay = time.Hour // the tests that need this sync set it
	t.Cleanup(func() {
		cancel()
		c.Wait()
	})
	return r, c
}

// blockingPutFs blocks the first Put until its context is cancelled.
type blockingPutFs struct {
	fs.Fs
	started chan struct{}
	first   chan struct{}
}

func (f *blockingPutFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	select {
	case <-f.first:
	default:
		close(f.first)
		close(f.started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.Fs.Put(ctx, in, src, options...)
}

// A rename while the file is uploading cancels that upload and uploads the
// file under its new name.
func TestItemRenameDuringUploadUploadsNewName(t *testing.T) {
	var f *blockingPutFs
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs {
		f = &blockingPutFs{Fs: inner, started: make(chan struct{}), first: make(chan struct{})}
		return f
	}, 10*time.Millisecond)
	item, _ := c.get("old.txt")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("renamed bytes"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))

	select {
	case <-f.started:
	case <-time.After(10 * time.Second):
		t.Fatal("upload never started")
	}
	require.NoError(t, c.Rename("old.txt", "new.txt", nil))
	require.Eventually(t, func() bool {
		_, err := r.Fremote.NewObject(context.Background(), "new.txt")
		return err == nil
	}, 10*time.Second, time.Millisecond)
	checkObject(t, r, "new.txt", "renamed bytes")
	_, err = r.Fremote.NewObject(context.Background(), "old.txt")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	// The clean-metadata save follows the upload; let it finish before TempDir cleanup.
	item, found := c.get("new.txt")
	require.True(t, found)
	require.Eventually(t, func() bool {
		uploading, queued := c.writeback.Stats()
		return !item.IsDirty() && uploading == 0 && queued == 0
	}, 10*time.Second, time.Millisecond)
}

// RemoveCreated removes the item of a file which could not be created with its
// files, but never one that somebody uses or changed.
func TestRemoveCreated(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	item := c.HandleItem("f", nil, true)
	require.NoError(t, item.Open(nil))
	assertPathExist(t, c.toOSPath("f"))

	require.Same(t, item, c.HandleItem("f", nil, false))
	assert.False(t, c.RemoveCreated(item))
	c.ReleaseHandle(item)

	require.True(t, c.RemoveCreated(item))
	require.NoError(t, item.Close(nil))
	c.ReleaseHandle(item)
	assertPathNotExist(t, c.toOSPath("f"))
	assertPathNotExist(t, c.toOSPathMeta("f"))
	assert.False(t, c.Exists("f"))

	item = c.HandleItem("f", nil, true)
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	assert.False(t, c.RemoveCreated(item))
	require.NoError(t, item.Close(nil))
	c.ReleaseHandle(item)
	assertPathExist(t, c.toOSPath("f"))
}
