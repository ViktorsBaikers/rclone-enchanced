package vfscache

import (
	"bytes"
	"context"
	"fmt"
	"os"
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
