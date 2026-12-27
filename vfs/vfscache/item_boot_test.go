package vfscache

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var original = strings.Repeat("o", 1000)

// cacheAfterRestart returns a cache which found the first cached bytes of
// "f" in the cache directory, after a restart of the program or of the machine.
func cacheAfterRestart(t *testing.T, machine bool, cached int) (*fstest.Run, *Cache, fs.Object) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	r.WriteObject(ctx, "f", original, time.Now().Add(-time.Hour))
	obj, err := c.fremote.NewObject(ctx, "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	n, err := item.ReadAt(make([]byte, len(original)), 0)
	require.NoError(t, err)
	require.Equal(t, len(original), n)
	require.NoError(t, item.Close(nil))
	item.mu.Lock()
	if cached < len(original) {
		item.info.Rs[0].Size = int64(cached)
		require.NoError(t, os.WriteFile(c.toOSPath("f"), append([]byte(original[:cached]), make([]byte, len(original)-cached)...), 0o600))
	}
	require.NoError(t, item._save())
	item.mu.Unlock()
	if machine {
		body, err := os.ReadFile(c.toOSPathMeta("f"))
		require.NoError(t, err)
		require.Contains(t, string(body), bootID())
		require.NoError(t, os.WriteFile(c.toOSPathMeta("f"), bytes.ReplaceAll(body, []byte(bootID()), []byte("earlier")), 0o600))
	}
	opt := *c.opt
	opt.WriteBack, opt.ChunkSize, opt.ReadAhead = 1, 1, 0
	ctx, cancel := context.WithCancel(ctx)
	c, err = New(ctx, c.fremote, &opt, addVirtual)
	require.NoError(t, err)
	t.Cleanup(func() {
		cancel()
		c.Wait()
	})
	return r, c, obj
}

// A file that is deleted or replaced on the remote while it is edited is
// uploaded as the edited original if all of it is cached, and never as a mix.
func TestRemoteChangesDuringEdit(t *testing.T) {
	ctx := context.Background()
	edited := original[:500] + "n" + original[501:]
	for _, machine := range []bool{false, true} {
		for _, cached := range []int{len(original), 600, 300} {
			for change, content := range map[string]string{
				"deleted": "", "replaced": strings.Repeat("r", 1000), "shorter": strings.Repeat("r", 400), "longer": strings.Repeat("r", 2000),
			} {
				for _, when := range []string{"before the write", "after the write", "after a read", "renamed", "opened again"} {
					name := strings.Join([]string{map[bool]string{false: "program", true: "machine"}[machine], strconv.Itoa(cached), change, when}, "/")
					t.Run(name, func(t *testing.T) {
						r, c, obj := cacheAfterRestart(t, machine, cached)
						changeRemote := func() {
							if content == "" {
								require.NoError(t, obj.Remove(ctx))
							} else {
								r.WriteObject(ctx, "f", content, time.Now())
							}
						}
						item, _ := c.get("f")
						require.NoError(t, item.Open(obj))
						if when == "before the write" {
							changeRemote()
						}
						_, err := item.WriteAt([]byte("n"), 500)
						require.NoError(t, err)
						buf := make([]byte, 100)
						if when == "after a read" {
							_, err = item.ReadAt(buf, 100)
							require.NoError(t, err)
							assert.Equal(t, original[:100], string(buf))
						}
						if when != "before the write" {
							changeRemote()
						}
						if when == "opened again" {
							o, _ := c.fremote.NewObject(ctx, "f")
							require.NoError(t, item.Open(o))
							require.NoError(t, item.Close(nil))
						}
						_, err = item.ReadAt(buf, 850)
						if err == nil {
							assert.Equal(t, original[:100], string(buf))
						} else {
							assert.Less(t, cached, len(original))
						}
						name := "f"
						if when == "renamed" {
							name = "g"
							var moved fs.Object
							if content != "" {
								o, err := c.fremote.NewObject(ctx, "f")
								require.NoError(t, err)
								moved, err = c.fremote.Features().Move(ctx, o, name)
								require.NoError(t, err)
							}
							require.NoError(t, c.Rename("f", name, moved))
						}
						require.NoError(t, item.Close(nil))
						if cached == len(original) {
							require.Eventually(t, func() bool { return !item.IsDirty() }, 10*time.Second, time.Millisecond)
							assert.Equal(t, edited, readRemote(t, r, name))
							item.mu.Lock()
							assert.Empty(t, item.info.Distrusted)
							item.mu.Unlock()
							return
						}
						require.Eventually(t, func() bool {
							item.mu.Lock()
							defer item.mu.Unlock()
							return item.incompleteLogged || !item.info.Dirty
						}, 10*time.Second, time.Millisecond)
						if !item.IsDirty() {
							assert.Equal(t, edited, readRemote(t, r, name), "all was fetched before the change")
						} else {
							assert.Equal(t, content, readRemote(t, r, name))
						}
					})
				}
			}
		}
	}
}

// The start opens each file that waits for its upload. That does not write to
// the disk before the cache is up, and the background makes up for it.
func TestStartDoesNotSync(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	for i := range 20 {
		item, _ := c.get(fmt.Sprintf("d/f%d", i))
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("contents"), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	syncs := atomic.Int32{}
	previous := fsync
	fsync = func(f *os.File) error {
		syncs.Add(1)
		return previous(f)
	}
	defer func() { fsync = previous }()
	ctx, cancel := context.WithCancel(context.Background())
	again, err := New(ctx, c.fremote, c.opt, addVirtual)
	require.NoError(t, err)
	defer again.Wait()
	defer cancel()
	assert.Zero(t, syncs.Load())
	assert.Len(t, again.writeback.Queue(), 20)
	assert.Eventually(t, func() bool { return syncs.Load() >= 20 }, 10*time.Second, 10*time.Millisecond)

	item, _ := again.get("d/f3")
	require.NoError(t, item.Open(nil))
	_, err = item.WriteAt([]byte("CON"), 0)
	require.NoError(t, err)
	assert.Equal(t, bootID(), diskInfo(t, again, "d/f3").Boot)
	require.NoError(t, item.Close(nil))
}

// Cached parts are fetched again for a change only if the machine was restarted
// since, not after each restart of rclone.
func TestChangeKeepsCacheAfterRestart(t *testing.T) {
	for _, machine := range []bool{false, true} {
		_, c, obj := cacheAfterRestart(t, machine, len(original))
		c.writeback.Suspend() // an upload would replace the "f" of the next round
		item, _ := c.get("f")
		require.NoError(t, item.Open(obj))
		_, err := item.WriteAt([]byte("n"), 500)
		require.NoError(t, err)
		item.mu.Lock()
		assert.Equal(t, !machine, item._present())
		assert.Equal(t, machine, len(item.info.Distrusted) != 0)
		item.mu.Unlock()
		require.NoError(t, item.Close(nil))
	}
}

// The parts from before a restart of the machine are used after all if the file
// has gone from the remote when it is uploaded.
func TestUploadTrustsCacheIfSourceIsGone(t *testing.T) {
	r, c, obj := cacheAfterRestart(t, true, len(original))
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	_, err := item.WriteAt([]byte("n"), 500)
	require.NoError(t, err)
	item.mu.Lock()
	require.False(t, item._present())
	item.o = nil // as after another restart
	item.mu.Unlock()
	require.NoError(t, obj.Remove(context.Background()))
	require.NoError(t, item.store(context.Background(), nil))
	assert.Equal(t, original[:500]+"n"+original[501:], readRemote(t, r, "f"))
	require.NoError(t, item.Close(nil))
}

// The version that was changed has another name after a rename that was only half
// done. It is found there also by what does not trust the cached data.
func TestUploadFindsMovedSource(t *testing.T) {
	half := func(t *testing.T, c *Cache, item *Item, obj fs.Object) {
		moved, err := c.fremote.Features().Move(context.Background(), obj, "g")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(c.toOSPath("g"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(c.toOSPath("g"), "blocks"), nil, 0o600))
		require.Error(t, c.Rename("f", "g", moved))
		item.mu.Lock()
		require.Equal(t, "g", item.info.MovedTo)
		item.o = nil // as after another restart
		item.mu.Unlock()
	}
	t.Run("power cut", func(t *testing.T) {
		r, c, obj := cacheAfterRestart(t, true, len(original))
		require.NoError(t, os.WriteFile(c.toOSPath("f"), make([]byte, len(original)), 0o600))
		item, _ := c.get("f")
		require.NoError(t, item.Open(obj))
		_, err := item.WriteAt([]byte("n"), 500)
		require.NoError(t, err)
		half(t, c, item, obj)
		require.NoError(t, item.store(context.Background(), nil))
		assert.True(t, original[:500]+"n"+original[501:] == readRemote(t, r, "f"))
		require.NoError(t, item.Close(nil))
	})
	t.Run("copy of the old version", func(t *testing.T) {
		_, c, obj := cacheAfterRestart(t, false, len(original))
		item, _ := c.get("f")
		require.NoError(t, item.Open(obj))
		require.NoError(t, item.Truncate(100))
		half(t, c, item, obj)
		item.mu.Lock()
		item.info.Legacy = true
		item.mu.Unlock()
		require.ErrorIs(t, item.store(context.Background(), nil), errHeldCutOff)
		require.NoError(t, item.Close(nil))
	})
}

// The changes of a file that was removed are not uploaded, though a handle still
// has them, and neither are those of a new file with the name in its place.
func TestRemovedFileIsNotUploaded(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	item := c.HandleItem("f", t, true)
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	c.Remove("f")
	successor, _ := c.get("f")
	require.NoError(t, successor.Open(nil))
	_, err = successor.WriteAt([]byte("half of"), 0)
	require.NoError(t, err)
	stored := false
	require.NoError(t, item.store(context.Background(), func(fs.Object) { stored = true }))
	assert.False(t, stored)
	assert.Empty(t, readRemote(t, r, "f"))
	require.NoError(t, item.Close(nil))
	c.ReleaseHandle(item)
	require.NoError(t, successor.Close(nil))
}

// Nobody gets an item for the old name of a file before its metadata has moved,
// or that would be taken for the metadata of a new file.
func TestOldNameWaitsForMove(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	item, _ := c.get("old")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	got := make(chan *Item, 1)
	require.NoError(t, c.RenameCaptured("old", "new", nil, nil, nil, func(swap func() error) error {
		if err := swap(); err != nil {
			return err
		}
		go func() {
			item, _ := c.get("old")
			got <- item
		}()
		select {
		case item := <-got:
			t.Error("the old name was free too early")
			got <- item
		case <-time.After(50 * time.Millisecond):
		}
		return nil
	}))
	assert.False(t, (<-got).IsDirty())
	assert.True(t, item.IsDirty())
	assert.Equal(t, "new", item.GetName())
}
