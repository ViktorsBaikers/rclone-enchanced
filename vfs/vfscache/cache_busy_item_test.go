package vfscache

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newBusyItemCache(t *testing.T) *Cache {
	opt := vfscommon.Opt
	opt.CachePollInterval, opt.CacheMaxAge = 0, fs.Duration(time.Nanosecond)
	opt.CacheMaxSize = 1
	opt.WriteBack, opt.HandleCaching = fs.Duration(time.Hour), 0
	_, c := newTestCacheOpt(t, opt)
	return c
}

func writeItem(t *testing.T, c *Cache, name string) *Item {
	item, _ := c.get(name)
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	return item
}

// An item can hold its lock while the disk syncs, for seconds. Nothing that looks
// at all items may keep the others from being opened meanwhile.
func TestCacheBusyItem(t *testing.T) {
	for name, look := range map[string]func(c *Cache){
		"Status":         func(c *Cache) { c.Status(10) },
		"Queue":          func(c *Cache) { c.Queue() },
		"DirtyItem":      func(c *Cache) { c.DirtyItem("busy") },
		"TotalInUse":     func(c *Cache) { c.TotalInUse() },
		"updateUsed":     func(c *Cache) { c.updateUsed() },
		"purgeOld":       func(c *Cache) { c.purgeOld(time.Nanosecond) },
		"purgeOverQuota": func(c *Cache) { c.purgeOverQuota() },
		"purgeClean":     func(c *Cache) { c.purgeClean() },
		"retryFailedResets": func(c *Cache) {
			c.errItems["busy"] = os.ErrInvalid
			c.retryFailedResets()
			assert.Len(t, c.errItems, 1)
			delete(c.errItems, "busy")
		},
		"clean": func(c *Cache) { c.clean(false) },
	} {
		t.Run(name, func(t *testing.T) {
			c := newBusyItemCache(t)
			busy := writeItem(t, c, "busy")
			c.updateUsed()
			busy.mu.Lock()
			looked, opened := make(chan struct{}), make(chan struct{})
			go func() { defer close(looked); look(c) }()
			time.Sleep(20 * time.Millisecond)
			go func() { defer close(opened); c.Item("other") }()
			select {
			case <-opened:
			case <-time.After(time.Second):
				t.Error("one busy item stops the whole cache")
			}
			if name == "retryFailedResets" {
				<-looked
			}
			busy.mu.Unlock()
			<-looked
			<-opened
			assert.Same(t, busy, c.DirtyItem("busy"))
			data, err := os.ReadFile(c.toOSPath("busy"))
			require.NoError(t, err)
			assert.Equal(t, "contents", string(data))
		})
	}
}

// A file with changes takes the name while DirtyItem waits for the one before.
func TestDirtyItemReplacedMeanwhile(t *testing.T) {
	c := newBusyItemCache(t)
	before, after := writeItem(t, c, "file"), writeItem(t, c, "new")
	before.mu.Lock()
	got := make(chan *Item)
	go func() { got <- c.DirtyItem("file") }()
	time.Sleep(20 * time.Millisecond)
	moved := make(chan error)
	go func() { moved <- c.Rename("new", "file", nil) }()
	time.Sleep(20 * time.Millisecond)
	before.mu.Unlock()
	item := <-got
	require.NoError(t, <-moved)
	assert.True(t, item == before || item == after, "the name had changes all the time")
	assert.Same(t, after, c.DirtyItem("file"))

	c.mu.Lock()
	c.item["file"] = before // as if the rename was still to come
	c.mu.Unlock()
	before.mu.Lock()
	go func() { got <- c.DirtyItem("file") }()
	time.Sleep(20 * time.Millisecond)
	c.mu.Lock()
	c.item["file"] = after
	c.mu.Unlock()
	before.info.Dirty = false
	before.mu.Unlock()
	assert.Same(t, after, <-got)
}

// The cleaner looks at the items without the lock of the cache first, so one can
// have lost its name to another file, whose data must stay.
func TestCleanItemThatLeft(t *testing.T) {
	c := newBusyItemCache(t)
	for i, remove := range []func(*Item){
		func(item *Item) { c.removeNotInUse(item, 0, false) },
		func(item *Item) { _, _ = c._reset(item) },
	} {
		name := fmt.Sprintf("file%d", i)
		left := newItem(c, name)
		item := writeItem(t, c, name)
		require.NotSame(t, left, item)
		c.mu.Lock()
		used := c.used
		remove(left)
		assert.Equal(t, used, c.used)
		c.mu.Unlock()
		assert.Same(t, item, c.DirtyItem(name))
		assert.FileExists(t, c.toOSPath(name))
		assert.FileExists(t, c.toOSPathMeta(name))
	}
}
