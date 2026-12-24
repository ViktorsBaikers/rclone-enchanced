package vfscache

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func diskInfo(t *testing.T, c *Cache, name string) (info Info) {
	t.Helper()
	in, err := os.Open(c.toOSPathMeta(name))
	require.NoError(t, err)
	defer func() { _ = in.Close() }()
	require.NoError(t, json.NewDecoder(in).Decode(&info)) // written ranges can follow
	return info
}

// Overwriting a file which exists on the remote saves the metadata about once
// per second, not once per write, and nothing is left unsaved for longer.
func TestItemOverwriteSaveRate(t *testing.T) {
	const writes, block = 400, 512
	r, c := newItemTestCache(t)
	obj := r.WriteObject(context.Background(), "big", string(make([]byte, writes*block)), time.Now())
	r.CheckRemoteItems(t, obj)
	o, err := r.Fremote.NewObject(context.Background(), "big")
	require.NoError(t, err)
	item, _ := c.get("big")
	require.NoError(t, item.Open(o))
	saves, held := 0, []*os.File{}
	defer func() {
		for _, f := range held {
			_ = f.Close()
		}
	}()
	start := time.Now()
	for i := range int64(writes) {
		_, err := item.WriteAt([]byte("x"), i*block)
		require.NoError(t, err)
		now, err := os.Stat(c.toOSPathMeta("big"))
		require.NoError(t, err)
		if len(held) != 0 {
			if old, err := held[len(held)-1].Stat(); err == nil && os.SameFile(old, now) {
				continue
			}
		}
		saves++
		f, err := os.Open(c.toOSPathMeta("big"))
		require.NoError(t, err)
		held = append(held, f)
	}
	assert.LessOrEqual(t, saves, saveBurst+2+int(time.Since(start)/saveInterval), "metadata saves")

	last := ranges.Range{Pos: (writes - 1) * block, Size: 1}
	assert.Eventually(t, func() bool { return diskInfo(t, c, "big").Rs.Present(last) }, 5*saveInterval, 10*time.Millisecond)
	assert.True(t, diskInfo(t, c, "big").Dirty)
	require.NoError(t, item.Close(nil))
	assert.False(t, diskInfo(t, c, "big").Dirty)
}

// A delayed metadata save does not bring back the metadata of a removed item.
func TestItemDelayedSaveAfterRemove(t *testing.T) {
	r, c := newItemTestCache(t)
	r.WriteObject(context.Background(), "gone", string(make([]byte, 100)), time.Now())
	o, err := r.Fremote.NewObject(context.Background(), "gone")
	require.NoError(t, err)
	item, _ := c.get("gone")
	require.NoError(t, item.Open(o))
	for i := range int64(saveBurst + 5) {
		_, err := item.WriteAt([]byte("x"), i)
		require.NoError(t, err)
	}
	c.Remove("gone")
	time.Sleep(saveInterval + 100*time.Millisecond)
	assert.NoFileExists(t, c.toOSPathMeta("gone"))
	require.NoError(t, item.Close(nil))
}

// A write which begins while the upload result is handed to the VFS finds the
// dirty flag on disk before it changes any byte.
func TestItemWriteDuringStoreFnSavesDirtyFirst(t *testing.T) {
	_, c := newItemTestCache(t)
	item, _ := c.get("file")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("old"), 0)
	require.NoError(t, err)
	began := make(chan bool, 1)
	_ = item.Close(func(fs.Object) {
		assert.False(t, diskInfo(t, c, "file").Dirty)
		go func() {
			item.mu.Lock()
			defer item.mu.Unlock()
			begin, err := item._beginWrite()
			assert.NoError(t, err)
			assert.True(t, diskInfo(t, c, "file").Dirty)
			assert.NoError(t, item._finishWrite(begin, true))
			began <- begin
		}()
		require.Eventually(t, func() bool {
			item.mu.Lock()
			defer item.mu.Unlock()
			return item.admissionChanging
		}, 10*time.Second, time.Millisecond)
	})
	assert.True(t, <-began)
}
