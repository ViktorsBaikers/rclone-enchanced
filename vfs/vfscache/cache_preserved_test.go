package vfscache

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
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

// Data kept aside can be the only copy of a change. It outlives every age and
// is named in the log at each start.
func TestPreservedFilesNeverExpire(t *testing.T) {
	logs := captureErrors(t)
	r, c, f := newOutageCache(t)
	f.restore()
	ctx := context.Background()
	r.WriteObject(ctx, "rem.txt", "remote bytes", time.Now())
	writeUnreadableEntry(t, c, "rem.txt", "local edit!!")
	require.NoError(t, os.MkdirAll(filepath.Join(c.root, "dir"), 0o700))
	old := writePreserved(t, c, "dir/old.txt", "1234567", 10000*time.Hour)
	require.NoError(t, c.reload(ctx))
	kept := keptUnreadable(t, c, "rem.txt")
	require.Len(t, kept, 1)

	for range 2 {
		c.updateUsed()
		c.purgeOld(time.Nanosecond)
		c.purgeOverQuota()
		c.purgeClean()
		assert.FileExists(t, old)
		assert.Equal(t, int64(19), c.updateUsed())
		assert.Equal(t, 1, logs.count(old))
		assert.Equal(t, 1, logs.count(filepath.Join(c.root, filepath.Base(kept[0]))))
		// The next start says so again.
		logs = captureErrors(t)
		c.item, c.preserved = map[string]*Item{}, map[string]struct{}{}
		require.NoError(t, c.reload(ctx))
	}
}

// A data file whose metadata is missing can hold changes that were not uploaded. It
// is only dropped if the remote has a file of the same size and time, or if nothing
// was written to it yet.
func TestDataWithoutMetadata(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	ctx := context.Background()
	now := time.Now()
	r.WriteObject(ctx, "size.txt", "remote bytes", now)
	r.WriteObject(ctx, "time.txt", "other bytes", now.Add(-time.Hour))
	r.WriteObject(ctx, "copy.txt", "local bytes", now)
	require.NoError(t, os.MkdirAll(c.root, 0o700))
	for _, name := range []string{"size.txt", "time.txt", "copy.txt", "only.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(c.root, name), []byte("local bytes"), 0o600))
		require.NoError(t, os.Chtimes(filepath.Join(c.root, name), now, now))
	}
	if runtime.GOOS == "linux" { // others do not tell that there is no data
		r.WriteObject(ctx, "nothing.txt", strings.Repeat("x", 1<<20), now.Add(-time.Hour))
		require.NoError(t, os.WriteFile(filepath.Join(c.root, "nothing.txt"), nil, 0o600))
		require.NoError(t, os.Truncate(filepath.Join(c.root, "nothing.txt"), 1<<20))
	}
	logs := captureErrors(t)
	require.NoError(t, c.reload(ctx))
	assert.Empty(t, keptUnreadable(t, c, "copy.txt"))
	assert.Empty(t, keptUnreadable(t, c, "nothing.txt"))
	for _, name := range []string{"size.txt", "time.txt", "only.txt"} {
		kept := keptUnreadable(t, c, name)
		require.Len(t, kept, 1, name)
		body, err := os.ReadFile(filepath.Join(c.root, filepath.Base(kept[0])))
		require.NoError(t, err)
		assert.Equal(t, "local bytes", string(body))
		assert.Equal(t, 1, logs.count(filepath.Base(kept[0])))
	}
	for _, name := range []string{"size.txt", "time.txt", "copy.txt", "only.txt"} {
		assert.NoFileExists(t, filepath.Join(c.root, name))
		assert.False(t, c.InUse(name))
	}
	assert.Equal(t, int64(33), c.updateUsed())
	checkObject(t, r, "size.txt", "remote bytes")
	checkObject(t, r, "time.txt", "other bytes")
	useName(t, c, func() *Item { item, _ := c.get("only.txt"); return item }())
	checkObject(t, r, "only.txt", "again")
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

	logs := captureLog(t, fs.SlogLevelNotice)
	c.purgeOverQuota()
	assert.Equal(t, 1, logs.count(filepath.Dir(p)))
	c.purgeClean()
	c.purgeOld(0)
	assert.FileExists(t, p)
	assert.Equal(t, int64(100), c.updateUsed())
}

// A power cut can leave the first metadata of a film empty. What is kept aside
// then counts with what is on the disk, not with the length of the film.
func TestKeptFilmCountsWhatIsOnTheDisk(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "plan9" {
		t.Skip("the size on the disk is not known here")
	}
	const filmSize, watchedSize = 64 << 20, 100 << 10
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 0)
	ctx := context.Background()
	r.WriteObject(ctx, "film.bin", strings.Repeat("f", filmSize), time.Now())
	r.WriteObject(ctx, "watched.bin", strings.Repeat("w", watchedSize), time.Now())
	require.NoError(t, os.MkdirAll(c.root, 0o700))
	require.NoError(t, os.WriteFile(c.toOSPath("film.bin"), []byte(strings.Repeat("f", 4096)), 0o600))
	require.NoError(t, os.Truncate(c.toOSPath("film.bin"), filmSize))
	require.NoError(t, os.WriteFile(c.toOSPathMeta("film.bin"), nil, 0o600))
	logs := captureErrors(t)
	require.NoError(t, c.reload(ctx))
	kept := keptUnreadable(t, c, "film.bin")
	require.Len(t, kept, 1)
	assert.Zero(t, logs.count("unsent"), "a copy of the remote file is not called a change")
	assert.Equal(t, 1, logs.count("delete it, unless the file can have changes"))

	obj, err := r.Fremote.NewObject(ctx, "watched.bin")
	require.NoError(t, err)
	item, _ := c.get("watched.bin")
	require.NoError(t, item.Open(obj))
	_, err = item.ReadAt(make([]byte, watchedSize), 0)
	require.NoError(t, err)
	c.opt.CacheMaxSize = 32 << 20
	assert.Less(t, c.updateUsed(), int64(1<<20))
	c.purgeOverQuota()
	c.purgeClean()
	assert.Equal(t, int64(watchedSize), item.getDiskSize(), "a file that is watched keeps its parts")
	require.NoError(t, item.Close(nil))
	assert.FileExists(t, kept[0])
}
