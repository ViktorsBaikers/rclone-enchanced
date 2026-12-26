package vfscache

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A dirty file which is shorter than its metadata says, as after a power cut,
// is never sent. It is kept aside with one ERROR line and its name is usable.
func TestItemShortDirtyDataKeptAside(t *testing.T) {
	const name = "cut.txt"
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "new", true: "changed"}[remote], func(t *testing.T) {
			logs := captureErrors(t)
			r, c, f := newOutageCache(t)
			f.restore()
			if remote {
				r.WriteObject(context.Background(), name, "remote bytes", time.Now())
			}
			writeDirtyEntry(t, c, name, strings.Repeat("x", 100), 100, 100, "")
			require.NoError(t, os.Truncate(c.toOSPath(name), 30))
			require.NoError(t, c.reload(context.Background()))
			item, _ := c.get(name)
			assert.False(t, item.IsDirty())
			kept := keptUnreadable(t, c, name)
			require.Len(t, kept, 1)
			got, err := os.ReadFile(kept[0])
			require.NoError(t, err)
			assert.Equal(t, strings.Repeat("x", 30), string(got))
			assert.Equal(t, 1, logs.count("cached file is shorter than recorded (30 of 100 bytes)"))
			time.Sleep(50 * time.Millisecond)
			assert.Zero(t, f.puts)
			if remote {
				checkObject(t, r, name, "remote bytes")
				return
			}
			_, err = r.Fremote.NewObject(context.Background(), name)
			require.ErrorIs(t, err, fs.ErrorObjectNotFound)
			useName(t, c, item)
			checkObject(t, r, name, "again")
		})
	}
}

// Shrinking an open file is recorded at once, so that a crash afterwards does
// not make it look cut.
func TestItemShrinkRecordedAtOnce(t *testing.T) {
	_, c := newItemTestCache(t)
	item, _ := c.get("file")
	require.NoError(t, item.Open(nil))
	for i := range int64(saveBurst + 5) {
		_, err := item.WriteAt([]byte("0123456789"), i*10)
		require.NoError(t, err)
	}
	require.NoError(t, item.Truncate(5))
	info := diskInfo(t, c, "file")
	assert.Equal(t, int64(5), info.Size)
	assert.False(t, info.Rs.Present(ranges.Range{Pos: 5, Size: 1}))
	require.NoError(t, item.Close(nil))
}
