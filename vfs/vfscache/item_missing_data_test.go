package vfscache

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const missingDataMsg = "cached data file is missing"

// useName writes, uploads and removes a new file under name.
func useName(t *testing.T, c *Cache, item *Item) {
	t.Helper()
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("again"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	require.Eventually(t, func() bool { return !item.IsDirty() }, 10*time.Second, time.Millisecond)
}

// Dirty metadata which an older version left behind without a data file does
// not block the name after a restart: it is dropped with one ERROR line.
func TestItemDirtyMetadataWithoutData(t *testing.T) {
	logs := captureErrors(t)
	r, c, f := newOutageCache(t)
	f.restore()
	writeDirtyEntry(t, c, "tmp.txt", "gone", 4, 4, "")
	require.NoError(t, os.Remove(c.toOSPath("tmp.txt")))
	require.NoError(t, c.reload(context.Background()))
	item, _ := c.get("tmp.txt")
	assert.False(t, item.IsDirty())
	assert.NoFileExists(t, c.toOSPathMeta("tmp.txt"))
	assert.Equal(t, 1, logs.count(missingDataMsg))
	assert.Empty(t, avInfos.get())
	useName(t, c, item)
	checkObject(t, r, "tmp.txt", "again")
}

// A dirty item whose data file disappears before the upload leaves the queue
// with an ERROR line instead of being retried for ever.
func TestItemDataRemovedBeforeUpload(t *testing.T) {
	logs := captureErrors(t)
	r, c, f := newOutageCache(t)
	f.restore()
	item, _ := c.get("tmp.txt")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("data"), 0)
	require.NoError(t, err)
	require.NoError(t, os.Remove(c.toOSPath("tmp.txt")))
	require.NoError(t, item.Close(nil))
	require.Eventually(t, func() bool {
		uploading, queued := c.writeback.Stats()
		return !item.IsDirty() && uploading == 0 && queued == 0
	}, 10*time.Second, time.Millisecond)
	assert.Equal(t, 1, logs.count(missingDataMsg))
	assert.Zero(t, f.puts)
	useName(t, c, item)
	checkObject(t, r, "tmp.txt", "again")
}

// Clean metadata of an uploaded file whose data file was deleted by hand is
// dropped as well.
func TestItemCleanMetadataWithoutData(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	item, _ := c.get("tmp.txt")
	useName(t, c, item)
	require.NoError(t, os.Remove(c.toOSPath("tmp.txt")))
	c.item = make(map[string]*Item)
	require.NoError(t, c.reload(context.Background()))
	item, _ = c.get("tmp.txt")
	assert.False(t, item.IsDirty())
	useName(t, c, item)
	checkObject(t, r, "tmp.txt", "again")
}
