package vfscache

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeUnreadableEntry writes cached data whose metadata was truncated.
func writeUnreadableEntry(t *testing.T, c *Cache, name, data string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(c.root, 0o700))
	require.NoError(t, os.MkdirAll(c.metaRoot, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(c.root, name), []byte(data), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(c.metaRoot, name), []byte(`{"ModTime":"20`), 0o600))
}

func keptUnreadable(t *testing.T, c *Cache, name string) []string {
	t.Helper()
	kept, err := filepath.Glob(filepath.Join(c.root, name+unreadableMetaSuffix+"*"))
	require.NoError(t, err)
	return kept
}

// Unreadable metadata with an existing remote object: the local data is
// kept aside, the item is dropped and the file reads the remote bytes.
func TestItemUnreadableMetaRemoteExists(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	ctx := context.Background()
	r.WriteObject(ctx, "rem.txt", "remote bytes", time.Now())
	writeUnreadableEntry(t, c, "rem.txt", "local edit!!")
	require.NoError(t, c.reload(ctx))

	item, _ := c.get("rem.txt")
	assert.False(t, item.IsDirty())
	obj, err := r.Fremote.NewObject(ctx, "rem.txt")
	require.NoError(t, err)
	require.NoError(t, item.Open(obj))
	buf := make([]byte, 12)
	n, err := item.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, "remote bytes", string(buf[:n]))
	require.NoError(t, item.Close(nil))

	kept := keptUnreadable(t, c, "rem.txt")
	require.Len(t, kept, 1)
	got, err := os.ReadFile(kept[0])
	require.NoError(t, err)
	assert.Equal(t, "local edit!!", string(got))
	removed, _ := item.RemoveNotInUse(0, false)
	assert.True(t, removed)
	assert.Zero(t, f.puts)
	checkObject(t, r, "rem.txt", "remote bytes")

	// The kept file survives a restart's walk and is not loaded as an item.
	require.NoError(t, c.reload(ctx))
	assert.Len(t, keptUnreadable(t, c, "rem.txt"), 1)
}

// Unreadable metadata without a remote object: presence is unknowable, so
// the sparse data file is preserved aside byte-identical and nothing is sent.
func TestItemUnreadableMetaNoRemotePreserved(t *testing.T) {
	_, c, f := newOutageCache(t)
	f.restore()
	writeUnreadableEntry(t, c, "only.txt", "ABCDE")
	require.NoError(t, os.Truncate(c.toOSPath("only.txt"), 10))
	require.NoError(t, c.reload(context.Background()))
	assert.Empty(t, avInfos.get())
	item, _ := c.get("only.txt")
	assert.False(t, item.IsDirty())
	assert.False(t, c.Exists("only.txt"))
	_, err := os.Stat(c.toOSPathMeta("only.txt"))
	assert.True(t, os.IsNotExist(err))
	kept := keptUnreadable(t, c, "only.txt")
	require.Len(t, kept, 1)
	got, err := os.ReadFile(kept[0])
	require.NoError(t, err)
	assert.Equal(t, "ABCDE\x00\x00\x00\x00\x00", string(got))
	time.Sleep(50 * time.Millisecond)
	assert.Zero(t, f.puts)
}

// Unreadable metadata whose lookup fails: nothing is decided or sent, the
// item stays retained and the lookup is retried.
func TestItemUnreadableMetaLookupErrorRetained(t *testing.T) {
	r, c, f := newOutageCache(t)
	writeUnreadableEntry(t, c, "wait.txt", "local bytes")
	require.NoError(t, c.reload(context.Background()))
	item, _ := c.get("wait.txt")
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.fails >= 3
	}, 20*time.Second, time.Millisecond)
	assert.True(t, item.IsDirty())
	f.mu.Lock()
	assert.Zero(t, f.puts)
	f.mu.Unlock()
	got, err := os.ReadFile(c.toOSPath("wait.txt"))
	require.NoError(t, err)
	assert.Equal(t, "local bytes", string(got))

	f.restore()
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	kept := keptUnreadable(t, c, "wait.txt")
	require.Len(t, kept, 1)
	got, err = os.ReadFile(kept[0])
	require.NoError(t, err)
	assert.Equal(t, "local bytes", string(got))
	f.mu.Lock()
	assert.Zero(t, f.puts)
	f.mu.Unlock()
	_, err = r.Fremote.NewObject(context.Background(), "wait.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
}
