package vfscache

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writePreserved(t *testing.T, c *Cache, name, data string, age time.Duration) string {
	t.Helper()
	require.NoError(t, os.MkdirAll(c.root, 0o700))
	p := filepath.Join(c.root, name+unreadableMetaSuffix+"1")
	require.NoError(t, os.WriteFile(p, []byte(data), 0o600))
	old := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(p, old, old))
	return p
}

func TestPreservedFilesCountInUsedSize(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	ctx := context.Background()
	r.WriteObject(ctx, "rem.txt", "remote bytes", time.Now())
	writeUnreadableEntry(t, c, "rem.txt", "local edit!!")
	writePreserved(t, c, "old.txt", "1234567", 0)
	require.NoError(t, c.reload(ctx))
	require.Len(t, keptUnreadable(t, c, "rem.txt"), 1)
	assert.Equal(t, int64(19), c.updateUsed())
}

func TestPreservedFilesExpireWithMaxAge(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	ctx := context.Background()
	r.WriteObject(ctx, "rem.txt", "remote bytes", time.Now())
	writeUnreadableEntry(t, c, "rem.txt", "local edit!!")
	stale := time.Now().Add(-48 * time.Hour)
	require.NoError(t, os.Chtimes(filepath.Join(c.root, "rem.txt"), stale, stale))
	oldPath := writePreserved(t, c, "old.txt", "1234567", 2*time.Hour)
	youngPath := writePreserved(t, c, "young.txt", "abc", 30*time.Minute)
	require.NoError(t, c.reload(ctx))

	c.updateUsed()
	c.purgeOld(time.Hour)
	assert.NoFileExists(t, oldPath)
	assert.FileExists(t, youngPath)
	kept := keptUnreadable(t, c, "rem.txt")
	require.Len(t, kept, 1, "preservation restarts the file's age")
	assert.Equal(t, int64(15), c.updateUsed())
	assert.False(t, strings.Contains(kept[0], "old.txt"))
}

func TestPreservedFilesSurviveQuotaPurge(t *testing.T) {
	opt := vfscommon.Opt
	opt.CachePollInterval = 0
	opt.WriteBack = 0
	opt.HandleCaching = 0
	opt.CacheMaxSize = 1
	_, c := newTestCacheOpt(t, opt)
	p := writePreserved(t, c, "big.txt", strings.Repeat("x", 100), 0)
	require.NoError(t, c.reload(context.Background()))

	c.purgeOverQuota()
	c.purgeClean()
	c.purgeOld(0)
	assert.FileExists(t, p)
	assert.Equal(t, int64(100), c.updateUsed())
}

// Preserved data may hold unsent changes, so it outlives a write-back delay
// longer than max age; max age <= 0 still never expires it.
func TestPreservedFilesKeptWithinWriteBack(t *testing.T) {
	opt := vfscommon.Opt
	opt.CachePollInterval = 0
	opt.WriteBack = fs.Duration(3 * time.Hour)
	_, c := newTestCacheOpt(t, opt)
	within := writePreserved(t, c, "within.txt", "abc", 2*time.Hour)
	past := writePreserved(t, c, "past.txt", "abcd", 4*time.Hour)
	require.NoError(t, c.reload(context.Background()))

	c.purgeOld(0)
	assert.FileExists(t, past)
	c.purgeOld(time.Hour)
	assert.FileExists(t, within)
	assert.NoFileExists(t, past)
	assert.Equal(t, int64(3), c.updateUsed())
}
