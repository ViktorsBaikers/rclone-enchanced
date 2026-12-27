package vfscache

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local" // import the local backend
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/lib/diskusage"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMain drives the tests
func TestMain(m *testing.M) {
	// Set once, as goroutines of earlier tests may still log.
	fs.GetConfig(context.Background()).LogLevel = fs.LogLevelDebug
	fs.SetLogger(testLogger{})
	fstest.TestMain(m)
}

// testLogger logs to the handler in testLog, or like the default if there is
// none.
type testLogger struct{ slog.Handler }

var testLog atomic.Pointer[slog.Handler]

func (testLogger) handler() slog.Handler {
	if h := testLog.Load(); h != nil {
		return *h
	}
	return slog.Default().Handler()
}

func (l testLogger) Enabled(ctx context.Context, level slog.Level) bool {
	return (testLog.Load() != nil || level >= fs.SlogLevelNotice) && l.handler().Enabled(ctx, level)
}

func (l testLogger) Handle(ctx context.Context, r slog.Record) error {
	return l.handler().Handle(ctx, r)
}

// captureLog collects the log lines from level on.
func captureLog(t *testing.T, level slog.Level) *lockedLog {
	l := new(lockedLog)
	var h slog.Handler = slog.NewTextHandler(l, &slog.HandlerOptions{Level: level})
	testLog.Store(&h)
	t.Cleanup(func() { testLog.Store(nil) })
	return l
}

// convert c.item to a string
func itemAsString(c *Cache) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for name, item := range c.item {
		out = append(out, fmt.Sprintf("name=%q opens=%d size=%d", filepath.ToSlash(name), item.opens, item.info.Size))
	}
	sort.Strings(out)
	return out
}

// convert c.item to a string
func itemSpaceAsString(c *Cache) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for name, item := range c.item {
		space := item.info.Rs.Size()
		out = append(out, fmt.Sprintf("name=%q opens=%d size=%d space=%d", filepath.ToSlash(name), item.opens, item.info.Size, space))
	}
	sort.Strings(out)
	return out
}

// open an item and write to it
func itemWrite(t *testing.T, item *Item, contents string) {
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte(contents), 0)
	require.NoError(t, err)
}

func assertPathNotExist(t *testing.T, path string) {
	_, err := os.Stat(path)
	assert.True(t, os.IsNotExist(err))
}

func assertPathExist(t *testing.T, path string) os.FileInfo {
	fi, err := os.Stat(path)
	assert.NoError(t, err)
	return fi
}

type avInfo struct {
	Remote string
	Size   int64
	IsDir  bool
}

// avInfoList is what the caches, which upload in the background, passed to
// addVirtual.
type avInfoList struct {
	mu    sync.Mutex
	infos []avInfo
}

var avInfos avInfoList

func (l *avInfoList) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos = nil
}

func (l *avInfoList) get() []avInfo {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.infos)
}

func addVirtual(remote string, size int64, isDir bool) error {
	avInfos.mu.Lock()
	defer avInfos.mu.Unlock()
	avInfos.infos = append(avInfos.infos, avInfo{
		Remote: remote,
		Size:   size,
		IsDir:  isDir,
	})
	return nil
}

func newTestCacheOpt(t *testing.T, opt vfscommon.Options) (r *fstest.Run, c *Cache) {
	r = fstest.NewRun(t)

	ctx, cancel := context.WithCancel(context.Background())

	avInfos.reset()
	c, err := New(ctx, r.Fremote, &opt, addVirtual)
	require.NoError(t, err)

	t.Cleanup(func() {
		cancel()
		c.Wait()
		err := c.CleanUp()
		require.NoError(t, err)
		assertPathNotExist(t, c.root)
	})

	return r, c
}

func newTestCache(t *testing.T) (r *fstest.Run, c *Cache) {
	opt := vfscommon.Opt

	// Disable the cache cleaner as it interferes with these tests
	opt.CachePollInterval = 0

	// Disable synchronous write
	opt.WriteBack = 0

	// Disable handle caching so existing tests get immediate close behavior
	opt.HandleCaching = 0

	return newTestCacheOpt(t, opt)
}

func TestCacheNew(t *testing.T) {
	r, c := newTestCache(t)

	assert.Contains(t, c.root, "vfs")
	assert.Contains(t, c.fcache.Root(), filepath.Base(r.Fremote.Root()))
	assert.Equal(t, []string(nil), itemAsString(c))

	// createItemDir
	p, err := c.createItemDir("potato")
	require.NoError(t, err)
	assert.Equal(t, "potato", filepath.Base(p))
	assert.Equal(t, []string(nil), itemAsString(c))

	fi := assertPathExist(t, filepath.Dir(p))
	assert.True(t, fi.IsDir())

	// get
	item, _ := c.get("potato")
	item2, _ := c.get("potato")
	assert.Equal(t, item, item2)
	assert.WithinDuration(t, time.Now(), item.info.ATime, time.Second)

	// open
	assert.Equal(t, []string{
		`name="potato" opens=0 size=0`,
	}, itemAsString(c))
	potato := c.Item("/potato")
	require.NoError(t, potato.Open(nil))
	assert.Equal(t, []string{
		`name="potato" opens=1 size=0`,
	}, itemAsString(c))
	assert.WithinDuration(t, time.Now(), potato.info.ATime, time.Second)
	assert.Equal(t, 1, potato.opens)

	// write the file
	require.NoError(t, potato.Truncate(5))
	atime := time.Now()
	potato.info.ATime = atime

	assert.Equal(t, []string{
		`name="potato" opens=1 size=5`,
	}, itemAsString(c))
	assert.True(t, atime.Equal(potato.info.ATime), fmt.Sprintf("%v != %v", atime, potato.info.ATime))

	// try purging with file open
	c.purgeOld(10 * time.Second)
	assertPathExist(t, p)

	// close
	assert.Equal(t, []string{
		`name="potato" opens=1 size=5`,
	}, itemAsString(c))
	require.NoError(t, potato.Truncate(6))
	assert.Equal(t, []string{
		`name="potato" opens=1 size=6`,
	}, itemAsString(c))
	require.NoError(t, potato.Close(nil))
	assert.Equal(t, []string{
		`name="potato" opens=0 size=6`,
	}, itemAsString(c))
	item, _ = c.get("potato")
	assert.WithinDuration(t, time.Now(), item.info.ATime, time.Second)
	assert.Equal(t, 0, item.opens)

	// try purging with file closed
	c.purgeOld(10 * time.Second)
	assertPathExist(t, p)

	//.. purge again with -ve age
	c.purgeOld(-10 * time.Second)
	assertPathNotExist(t, p)

	// clean - have tested the internals already
	c.clean(false)
}

func TestCacheOpens(t *testing.T) {
	_, c := newTestCache(t)

	assert.Equal(t, []string(nil), itemAsString(c))
	potato := c.Item("potato")
	require.NoError(t, potato.Open(nil))
	assert.Equal(t, []string{
		`name="potato" opens=1 size=0`,
	}, itemAsString(c))
	require.NoError(t, potato.Open(nil))
	assert.Equal(t, []string{
		`name="potato" opens=2 size=0`,
	}, itemAsString(c))
	require.NoError(t, potato.Close(nil))
	assert.Equal(t, []string{
		`name="potato" opens=1 size=0`,
	}, itemAsString(c))
	require.NoError(t, potato.Close(nil))
	assert.Equal(t, []string{
		`name="potato" opens=0 size=0`,
	}, itemAsString(c))

	require.NoError(t, potato.Open(nil))
	a1 := c.Item("a//b/c/d/one")
	a2 := c.Item("a/b/c/d/e/two")
	a3 := c.Item("a/b/c/d/e/f/three")
	require.NoError(t, a1.Open(nil))
	require.NoError(t, a2.Open(nil))
	require.NoError(t, a3.Open(nil))
	assert.Equal(t, []string{
		`name="a/b/c/d/e/f/three" opens=1 size=0`,
		`name="a/b/c/d/e/two" opens=1 size=0`,
		`name="a/b/c/d/one" opens=1 size=0`,
		`name="potato" opens=1 size=0`,
	}, itemAsString(c))
	require.NoError(t, potato.Close(nil))
	require.NoError(t, a1.Close(nil))
	require.NoError(t, a2.Close(nil))
	require.NoError(t, a3.Close(nil))
	assert.Equal(t, []string{
		`name="a/b/c/d/e/f/three" opens=0 size=0`,
		`name="a/b/c/d/e/two" opens=0 size=0`,
		`name="a/b/c/d/one" opens=0 size=0`,
		`name="potato" opens=0 size=0`,
	}, itemAsString(c))
}

// test the open, createItemDir, purge, close, purge sequence
func TestCacheOpenMkdir(t *testing.T) {
	_, c := newTestCache(t)

	// open
	potato := c.Item("sub/potato")
	require.NoError(t, potato.Open(nil))

	assert.Equal(t, []string{
		`name="sub/potato" opens=1 size=0`,
	}, itemAsString(c))

	// createItemDir
	p, err := c.createItemDir("sub/potato")
	require.NoError(t, err)
	assert.Equal(t, "potato", filepath.Base(p))
	assert.Equal(t, []string{
		`name="sub/potato" opens=1 size=0`,
	}, itemAsString(c))

	// test directory exists
	fi := assertPathExist(t, filepath.Dir(p))
	assert.True(t, fi.IsDir())

	// clean the cache
	c.purgeOld(-10 * time.Second)

	// test directory still exists
	fi = assertPathExist(t, filepath.Dir(p))
	assert.True(t, fi.IsDir())

	// close
	require.NoError(t, potato.Close(nil))

	assert.Equal(t, []string{
		`name="sub/potato" opens=0 size=0`,
	}, itemAsString(c))

	// clean the cache
	c.purgeOld(-10 * time.Second)
	c.purgeEmptyDirs("", true)

	assert.Equal(t, []string(nil), itemAsString(c))

	// test directory does not exist
	assertPathNotExist(t, filepath.Dir(p))
}

func TestCachePurgeOld(t *testing.T) {
	_, c := newTestCache(t)

	// Test funcs
	c.purgeOld(-10 * time.Second)

	potato2 := c.Item("sub/dir2/potato2")
	require.NoError(t, potato2.Open(nil))
	potato := c.Item("sub/dir/potato")
	require.NoError(t, potato.Open(nil))
	require.NoError(t, potato2.Close(nil))
	require.NoError(t, potato.Open(nil))

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=2 size=0`,
		`name="sub/dir2/potato2" opens=0 size=0`,
	}, itemAsString(c))

	c.purgeOld(-10 * time.Second)

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=2 size=0`,
	}, itemAsString(c))

	require.NoError(t, potato.Close(nil))

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=1 size=0`,
	}, itemAsString(c))

	c.purgeOld(-10 * time.Second)

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=1 size=0`,
	}, itemAsString(c))

	require.NoError(t, potato.Close(nil))

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=0`,
	}, itemAsString(c))

	c.purgeOld(10 * time.Second)

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=0`,
	}, itemAsString(c))

	c.purgeOld(-10 * time.Second)

	assert.Equal(t, []string(nil), itemAsString(c))
}

func TestCachePurgeOverQuota(t *testing.T) {
	_, c := newTestCache(t)

	// Test funcs

	// Make some test files
	potato := c.Item("sub/dir/potato")
	itemWrite(t, potato, "hello")

	potato2 := c.Item("sub/dir2/potato2")
	itemWrite(t, potato2, "hello2")

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=1 size=5`,
		`name="sub/dir2/potato2" opens=1 size=6`,
	}, itemAsString(c))

	// Check nothing removed
	c.opt.CacheMaxSize = 1
	c.purgeOverQuota()

	// Close the files
	require.NoError(t, potato.Close(nil))
	require.NoError(t, potato2.Close(nil))

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=5`,
		`name="sub/dir2/potato2" opens=0 size=6`,
	}, itemAsString(c))

	// Update the stats to read the total size
	c.updateUsed()

	// make potato2 definitely after potato
	t1 := time.Now().Add(10 * time.Second)
	potato2.info.ATime = t1

	// Check only potato removed to get below quota
	c.opt.CacheMaxSize = 10
	c.purgeOverQuota()
	assert.Equal(t, int64(6), c.used)

	assert.Equal(t, []string{
		`name="sub/dir2/potato2" opens=0 size=6`,
	}, itemAsString(c))

	// Put potato back
	potato = c.Item("sub/dir/potato")
	require.NoError(t, potato.Open(nil))
	require.NoError(t, potato.Truncate(5))
	require.NoError(t, potato.Close(nil))

	// Update the stats to read the total size
	c.updateUsed()

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=5`,
		`name="sub/dir2/potato2" opens=0 size=6`,
	}, itemAsString(c))

	// make potato definitely after potato2
	t2 := t1.Add(20 * time.Second)
	potato.info.ATime = t2

	// Check only potato2 removed to get below quota
	c.opt.CacheMaxSize = 10
	c.purgeOverQuota()
	assert.Equal(t, int64(5), c.used)
	c.purgeEmptyDirs("", true)

	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=5`,
	}, itemAsString(c))

	// Now purge everything
	c.opt.CacheMaxSize = 1
	c.purgeOverQuota()
	assert.Equal(t, int64(0), c.used)
	c.purgeEmptyDirs("", true)

	assert.Equal(t, []string(nil), itemAsString(c))

	// Check nothing left behind
	c.clean(false)
	assert.Equal(t, int64(0), c.used)
	assert.Equal(t, []string(nil), itemAsString(c))
}

func TestCachePurgeMinFreeSpace(t *testing.T) {
	du, err := diskusage.New(config.GetCacheDir())
	if err == diskusage.ErrUnsupported {
		t.Skip(err)
	}
	// We've tested the quota mechanism already, so just test the
	// min free space quota is working.
	_, c := newTestCache(t)

	// First set free space quota very small and check it is OK
	c.opt.CacheMinFreeSpace = 1
	assert.True(t, c.minFreeSpaceQuotaOK())
	assert.True(t, c.quotasOK())

	// Now set it a bit larger than the current disk available and check it is BAD
	c.opt.CacheMinFreeSpace = fs.SizeSuffix(du.Available) + fs.Gibi
	assert.False(t, c.minFreeSpaceQuotaOK())
	assert.False(t, c.quotasOK())
}

// test reset clean files
func TestCachePurgeClean(t *testing.T) {
	r, c := newItemTestCache(t)
	contents, obj, potato1 := newFile(t, r, c, "existing")
	_ = contents

	// Open the object to create metadata for it
	require.NoError(t, potato1.Open(obj))
	require.NoError(t, potato1.Open(obj))

	size, err := potato1.GetSize()
	require.NoError(t, err)
	assert.Equal(t, int64(100), size)

	// Read something to instantiate the cache file
	buf := make([]byte, 10)
	_, err = potato1.ReadAt(buf, 10)
	require.NoError(t, err)

	// Test cache file present
	_, err = os.Stat(potato1.c.toOSPath(potato1.name))
	require.NoError(t, err)

	// Add some potatoes
	potato2 := c.Item("sub/dir/potato2")
	require.NoError(t, potato2.Open(nil))
	require.NoError(t, potato2.Truncate(5))

	potato3 := c.Item("sub/dir/potato3")
	require.NoError(t, potato3.Open(nil))
	require.NoError(t, potato3.Truncate(6))

	c.updateUsed()
	c.opt.CacheMaxSize = 1
	c.purgeClean()
	assert.Equal(t, []string{
		`name="existing" opens=2 size=100 space=0`,
		`name="sub/dir/potato2" opens=1 size=5 space=5`,
		`name="sub/dir/potato3" opens=1 size=6 space=6`,
	}, itemSpaceAsString(c))
	assert.Equal(t, int64(11), c.used)

	require.NoError(t, potato2.Close(nil))
	c.opt.CacheMaxSize = 1
	c.purgeClean()
	assert.Equal(t, []string{
		`name="existing" opens=2 size=100 space=0`,
		`name="sub/dir/potato3" opens=1 size=6 space=6`,
	}, itemSpaceAsString(c))
	assert.Equal(t, int64(6), c.used)

	require.NoError(t, potato1.Close(nil))
	require.NoError(t, potato1.Close(nil))
	require.NoError(t, potato3.Close(nil))

	// Remove all files now.  The are all not in use.
	// purgeClean does not remove empty cache files. purgeOverQuota does.
	// So we use purgeOverQuota here for the cleanup.
	c.opt.CacheMaxSize = 1
	c.purgeOverQuota()

	c.purgeEmptyDirs("", true)

	assert.Equal(t, []string(nil), itemAsString(c))
}

func TestCacheInUse(t *testing.T) {
	_, c := newTestCache(t)

	assert.False(t, c.InUse("potato"))

	potato := c.Item("potato")

	assert.False(t, c.InUse("potato"))

	require.NoError(t, potato.Open(nil))

	assert.True(t, c.InUse("potato"))

	require.NoError(t, potato.Close(nil))

	assert.False(t, c.InUse("potato"))
}

func TestCacheDirtyItem(t *testing.T) {
	_, c := newTestCache(t)

	assert.Nil(t, c.DirtyItem("potato"))

	potato := c.Item("potato")

	assert.Nil(t, c.DirtyItem("potato"))

	require.NoError(t, potato.Open(nil))
	require.NoError(t, potato.Truncate(5))

	assert.Equal(t, potato, c.DirtyItem("potato"))

	require.NoError(t, potato.Close(nil))

	assert.Nil(t, c.DirtyItem("potato"))
}

func TestCacheExistsAndRemove(t *testing.T) {
	_, c := newTestCache(t)

	assert.False(t, c.Exists("potato"))

	potato := c.Item("potato")

	assert.False(t, c.Exists("potato"))

	require.NoError(t, potato.Open(nil))

	assert.True(t, c.Exists("potato"))

	require.NoError(t, potato.Close(nil))

	assert.True(t, c.Exists("potato"))

	c.Remove("potato")

	assert.False(t, c.Exists("potato"))

}

func TestCacheRename(t *testing.T) {
	_, c := newTestCache(t)

	// setup

	assert.False(t, c.Exists("potato"))
	potato := c.Item("potato")
	require.NoError(t, potato.Open(nil))
	require.NoError(t, potato.Close(nil))
	assert.True(t, c.Exists("potato"))

	osPath := c.toOSPath("potato")
	osPathMeta := c.toOSPathMeta("potato")
	assertPathExist(t, osPath)
	assertPathExist(t, osPathMeta)

	// rename potato -> newPotato

	require.NoError(t, c.Rename("potato", "newPotato", nil))
	assertPathNotExist(t, osPath)
	assertPathNotExist(t, osPathMeta)
	assert.False(t, c.Exists("potato"))

	osPath = c.toOSPath("newPotato")
	osPathMeta = c.toOSPathMeta("newPotato")
	assertPathExist(t, osPath)
	assertPathExist(t, osPathMeta)
	assert.True(t, c.Exists("newPotato"))

	// rename newPotato -> sub/newPotato

	require.NoError(t, c.Rename("newPotato", "sub/newPotato", nil))
	assertPathNotExist(t, osPath)
	assertPathNotExist(t, osPathMeta)
	assert.False(t, c.Exists("potato"))

	osPath = c.toOSPath("sub/newPotato")
	osPathMeta = c.toOSPathMeta("sub/newPotato")
	assertPathExist(t, osPath)
	assertPathExist(t, osPathMeta)
	assert.True(t, c.Exists("sub/newPotato"))

	// remove

	c.Remove("sub/newPotato")
	assertPathNotExist(t, osPath)
	assertPathNotExist(t, osPathMeta)
	assert.False(t, c.Exists("sub/newPotato"))

	// nonexistent file - is ignored
	assert.NoError(t, c.Rename("nonexist", "nonexist2", nil))
}

func TestCacheCleaner(t *testing.T) {
	opt := vfscommon.Opt
	opt.CachePollInterval = fs.Duration(10 * time.Millisecond)
	opt.CacheMaxAge = fs.Duration(20 * time.Millisecond)
	_, c := newTestCacheOpt(t, opt)

	time.Sleep(time.Duration(2 * opt.CachePollInterval))

	potato := c.Item("potato")
	potato2, found := c.get("potato")
	assert.Equal(t, fmt.Sprintf("%p", potato), fmt.Sprintf("%p", potato2))
	assert.True(t, found)

	for range 100 {
		time.Sleep(time.Duration(10 * opt.CachePollInterval))
		potato2, found = c.get("potato")
		if !found {
			break
		}
	}

	assert.NotEqual(t, fmt.Sprintf("%p", potato), fmt.Sprintf("%p", potato2))
	assert.False(t, found)
}

func TestCacheKickCleaner(t *testing.T) {
	// kickCleaner runs KickCleaner and reports whether it returned in time.
	kickCleaner := func(t *testing.T, c *Cache) bool {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.KickCleaner()
		}()
		select {
		case <-done:
			return true
		case <-time.After(2 * time.Second):
			return false
		}
	}

	// Only the cleaner clears the out of space condition, so with no cleaner
	// running a KickCleaner which waited for it would never return.
	for _, interval := range []fs.Duration{0, -1} {
		t.Run("CleanerDisabled/"+interval.String(), func(t *testing.T) {
			opt := vfscommon.Opt
			opt.CachePollInterval = interval
			_, c := newTestCacheOpt(t, opt)
			assert.True(t, kickCleaner(t, c), "KickCleaner did not return with the cleaner disabled")
		})
	}

}

func TestCacheSetModTime(t *testing.T) {
	_, c := newTestCache(t)

	t1 := time.Date(2010, 1, 2, 3, 4, 5, 9, time.UTC)

	potato := c.Item("potato")
	require.NoError(t, potato.Open(nil))
	require.NoError(t, potato.Truncate(5))
	require.NoError(t, potato.Close(nil))

	c.SetModTime("potato", t1, nil)
	osPath := potato.c.toOSPath("potato")
	fi, err := os.Stat(osPath)
	require.NoError(t, err)

	fstest.AssertTimeEqualWithPrecision(t, "potato", t1, fi.ModTime(), time.Second)
}

func TestCacheTotaInUse(t *testing.T) {
	_, c := newTestCache(t)

	assert.Equal(t, int(0), c.TotalInUse())

	potato := c.Item("potato")
	assert.Equal(t, int(0), c.TotalInUse())

	require.NoError(t, potato.Open(nil))
	assert.Equal(t, int(1), c.TotalInUse())

	require.NoError(t, potato.Truncate(5))
	assert.Equal(t, int(1), c.TotalInUse())

	potato2 := c.Item("potato2")
	assert.Equal(t, int(1), c.TotalInUse())

	require.NoError(t, potato2.Open(nil))
	assert.Equal(t, int(2), c.TotalInUse())

	require.NoError(t, potato2.Close(nil))
	assert.Equal(t, int(1), c.TotalInUse())

	require.NoError(t, potato.Close(nil))
	assert.Equal(t, int(0), c.TotalInUse())
}

func TestCacheDump(t *testing.T) {
	_, c := newTestCache(t)

	out := (*Cache)(nil).Dump()
	assert.Equal(t, "Cache: <nil>\n", out)

	out = c.Dump()
	assert.Equal(t, "Cache{\n}\n", out)

	c.Item("potato")

	out = c.Dump()
	want := "Cache{\n\t\"potato\": "
	assert.Equal(t, want, out[:len(want)])

	c.Remove("potato")

	out = c.Dump()
	assert.Equal(t, "Cache{\n}\n", out)
}

func TestCacheStats(t *testing.T) {
	_, c := newTestCache(t)

	out := c.Stats()
	assert.Equal(t, int64(0), out["bytesUsed"])
	assert.Equal(t, 0, out["erroredFiles"])
	assert.Equal(t, 0, out["files"])
	assert.Equal(t, 0, out["uploadsInProgress"])
	assert.Equal(t, 0, out["uploadsQueued"])
}

func TestCacheQueue(t *testing.T) {
	_, c := newTestCache(t)

	out := c.Queue()

	// We've checked the contents of queue in the writeback tests
	// Just check it is present here
	queue, found := out["queue"]
	require.True(t, found)
	_, ok := queue.([]writeback.QueueInfo)
	require.True(t, ok)
}

func TestCacheStatus(t *testing.T) {
	opt := vfscommon.Opt
	opt.CachePollInterval = 0
	opt.WriteBack = fs.Duration(time.Hour)
	_, c := newTestCacheOpt(t, opt)
	started, finish := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(finish) })
	wait := func(context.Context) error {
		started <- struct{}{}
		<-finish
		return nil
	}
	now := time.Now()
	for i := range 600 {
		id := c.writeback.Add(0, fmt.Sprintf("%03d", i), int64(i), true, wait)
		require.NoError(t, c.writeback.SetExpiry(id, now.Add(time.Duration(1000-i)*time.Second), 0))
		if i == 7 {
			require.NoError(t, c.writeback.SetExpiry(id, now, 0))
			<-started
		}
	}
	status := c.Status(500)
	assert.Equal(t, c.root, status.Dir)
	assert.Equal(t, 600, status.WaitingFiles)
	assert.Equal(t, int64(600*599/2), status.WaitingBytes)
	require.Len(t, status.Files, 500)
	assert.Equal(t, "007", status.Files[0].Remote)
	assert.True(t, status.Files[0].Uploading)
	for i, file := range status.Files[1:] {
		require.Equal(t, fmt.Sprintf("%03d", 599-i), file.Remote)
		require.False(t, file.Uploading)
		require.InDelta(t, 401+i, file.DueIn, 30)
	}
	assert.Positive(t, status.FreeBytes)
	assert.Greater(t, status.TotalBytes, status.FreeBytes)
	assert.Len(t, c.Status(1000).Files, 600)
}

func TestCacheQueueSetExpiry(t *testing.T) {
	_, c := newTestCache(t)

	// Check this returns the correct error when called so we know
	// it is plumbed in correctly. The actual tests are done in
	// writeback.
	err := c.QueueSetExpiry(123123, time.Now(), 0)
	assert.Equal(t, writeback.ErrorIDNotFound, err)
}

// The cleaner runs each minute. It says something only if there is news, and once
// an hour that it is alive.
func TestCacheCleanedIsLoggedForNews(t *testing.T) {
	_, c := newTestCache(t)
	log := captureLog(t, slog.LevelInfo)
	cleaned := func() int {
		c.clean(false)
		return log.count("vfs cache: cleaned: ")
	}
	assert.Equal(t, 1, cleaned(), "at the start")
	assert.Equal(t, 1, cleaned(), "nothing new")

	potato := c.Item("potato")
	itemWrite(t, potato, "hello")
	assert.Equal(t, 2, cleaned(), "a new file")
	assert.Equal(t, 2, cleaned(), "nothing new")
	require.NoError(t, potato.Truncate(3))
	assert.Equal(t, 3, cleaned(), "another size")

	c.cleanedAt = c.cleanedAt.Add(-time.Hour)
	assert.Equal(t, 4, cleaned(), "an hour later")
	assert.Equal(t, 4, cleaned(), "nothing new")
}

// Somebody asks for an unsent file under its old name between the rename of the
// file and that of the rest of the directory.
func TestCacheDirRenameLateName(t *testing.T) {
	_, c := newTestCache(t)
	item, _ := c.get("a/f")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("not sent yet"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	require.NoError(t, c.DirRenameFile("a/f", "b/f", nil, func(swap func() error) error { return swap() }))
	require.False(t, c.Exists("a/f"))
	require.NoError(t, c.DirRename("a", "b", nil))
	now, found := c.get("b/f")
	require.True(t, found)
	require.True(t, now.Exists(), "the data of the unsent file are gone")
	require.True(t, now == item)
	size, err := now.GetSize()
	require.NoError(t, err)
	require.Equal(t, int64(12), size)
}

// The rename of a directory never costs a file its changes because there is one
// with the new name already.
func TestCacheDirRenameKeepsChanges(t *testing.T) {
	for _, both := range []bool{false, true} {
		t.Run(fmt.Sprint("both=", both), func(t *testing.T) {
			r, c := newTestCache(t)
			c.opt.WriteBack = fs.Duration(time.Hour)
			want := map[string]string{"b/f": "changes of b"}
			if both {
				want["a/f"] = "changes of a"
			}
			for name, contents := range want {
				item, _ := c.get(name)
				require.NoError(t, item.Open(nil))
				_, err := item.WriteAt([]byte(contents), 0)
				require.NoError(t, err)
				require.NoError(t, item.Close(nil))
			}
			check := func(c *Cache) {
				t.Helper()
				for name, contents := range want {
					require.NotNil(t, c.DirtyItem(name), name)
					assert.Equal(t, contents, string(readItem(t, c, name)))
				}
				assert.Len(t, c.Queue()["queue"], len(want))
			}
			swap := func(swap func() error) error { return swap() }
			assert.Equal(t, both, c.DirRenameFile("a/f", "b/f", nil, swap) != nil)
			check(c)
			assert.Equal(t, both, c.DirRename("a", "b", nil) != nil)
			check(c)

			// rclone is killed after the directory moved on the remote
			r.WriteObject(context.Background(), "b/other", "", time.Now())
			pause := c.PauseDirUploads("a")
			require.NoError(t, pause.RecordDirMove("a", "b"))
			image := killImage(t)
			pause.Resume()
			withImage(t, c, image, check)
		})
	}
}

// A file and a folder change places under one name, on the remote or here.
func TestCacheFileAndFolderChangePlaces(t *testing.T) {
	opt := vfscommon.Opt
	opt.CachePollInterval = 0
	opt.HandleCaching = 0
	opt.WriteBack = fs.Duration(time.Hour)
	_, c := newTestCacheOpt(t, opt)
	write := func(name, contents string) error {
		item, err := c.OpenHandle(c.HandleItem(name, nil, true), func() (fs.Object, error) { return nil, nil }, nil)
		if err != nil {
			return err
		}
		_, err = item.WriteAt([]byte(contents), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
		c.ReleaseHandle(item)
		return nil
	}
	clean := func(name string) {
		item := c.Item(name)
		item.mu.Lock()
		defer item.mu.Unlock()
		item.info.Dirty = false
	}

	require.NoError(t, write("a/b/file", "in a folder"))
	assert.Error(t, write("a", "unsent changes stay"))
	assertPathExist(t, c.toOSPath("a/b/file"))
	assert.True(t, c.Remove("a") || !c.has("a"))
	clean("a/b/file")
	require.NoError(t, write("a", "now a file"))
	assert.False(t, c.has("a/b/file"))

	clean("a")
	require.NoError(t, write("a/b/file", "a folder again"))
	assert.False(t, c.has("a"))

	require.NoError(t, write("old", "renamed"))
	clean("a/b/file")
	require.NoError(t, c.Rename("old", "a", nil))
	assert.Equal(t, int64(7), assertPathExist(t, c.toOSPath("a")).Size())

	require.NoError(t, write("moved/file", "unsent"))
	for _, record := range []func(*Pause) error{
		func(pause *Pause) error {
			return pause.RecordMove("moved/file", "a/file", object.NewMemoryObject("moved/file", time.Now(), []byte("unsent")), false)
		},
		func(pause *Pause) error { return pause.RecordDirMove("moved", "a/moved") },
	} {
		clean("a")
		pause := c.PauseUploads("moved/file")
		assert.NoError(t, record(pause))
		pause.dropRecord()
		pause.Resume()
		assert.False(t, c.has("a"))
		require.NoError(t, write("a", "a file again"))
	}
}

// The same for what was read just before, which is still open in the grace period.
func TestCacheFileAndFolderChangePlacesInGracePeriod(t *testing.T) {
	r, c := newItemTestCacheHandleCaching(t, time.Minute)
	read := func(name string) {
		contents, obj, item := newFile(t, r, c, name)
		require.NoError(t, item.Open(obj))
		buf := make([]byte, len(contents))
		_, err := item.ReadAt(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, contents, string(buf))
		require.NoError(t, item.Close(nil))
	}
	read("a/b/file")
	require.NoError(t, operations.Purge(context.Background(), r.Fremote, ""))
	read("a")
	require.NoError(t, operations.Purge(context.Background(), r.Fremote, ""))
	read("a/b/file")
	read("other")
	require.NoError(t, operations.Purge(context.Background(), r.Fremote, ""))
	require.NoError(t, c.Rename("other", "a", nil))
	assert.False(t, c.has("a/b/file"))
	assertPathExist(t, c.toOSPath("a"))
}
