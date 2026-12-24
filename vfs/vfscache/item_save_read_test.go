package vfscache

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openedObject counts how often it is read.
type openedObject struct {
	fs.Object
	opens *int
}

func (o openedObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	*o.opens++
	return o.Object.Open(ctx, options...)
}

// What was read from a file that is still open is not read from the remote again
// after a kill or a normal end of rclone, and costs one save for what is new.
func TestReadPartsOutliveOpenFile(t *testing.T) {
	const size = 1 << 20
	content := bytes.Repeat([]byte("film "), size/5+1)[:size]
	for name, end := range map[string]func(c *Cache, cancel func()){
		"kill after a run of the cleaner": func(c *Cache, _ func()) { c.clean(false) },
		"normal end": func(c *Cache, cancel func()) {
			cancel()
			c.Wait()
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r, first := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			r.WriteObject(ctx, "f", string(content), time.Now().Add(-time.Hour))
			obj, err := first.fremote.NewObject(ctx, "f")
			require.NoError(t, err)
			opt := *first.opt
			opt.ReadAhead = 0
			c, err := New(ctx, first.fremote, &opt, addVirtual)
			require.NoError(t, err)
			syncs := 0
			previous := fsync
			fsync = func(f *os.File) error { syncs++; return previous(f) }
			defer func() { fsync = previous }()

			item, _ := c.get("f")
			require.NoError(t, item.Open(obj))
			got := make([]byte, size)
			_, err = item.ReadAt(got, 0)
			require.NoError(t, err)
			saves := func() int {
				item.mu.Lock()
				defer item.mu.Unlock()
				return item.saves
			}
			before := saves()
			end(c, cancel)
			assert.Equal(t, before+1, saves())
			end(c, cancel)
			assert.Equal(t, before+1, saves(), "nothing new to save")
			assert.Zero(t, syncs)

			opens := 0
			withImage(t, c, killImage(t), func(c *Cache) {
				item, _ := c.get("f")
				require.NoError(t, item.Open(openedObject{obj, &opens}))
				clear(got)
				_, err = item.ReadAt(got, 0)
				require.NoError(t, err)
				require.NoError(t, item.Close(nil))
			})
			assert.True(t, bytes.Equal(content, got))
			assert.Zero(t, opens)
			require.NoError(t, item.Close(nil))
		})
	}
}

// The metadata of a file with unsent changes waits for a sync of its data, so the
// cleaner leaves it to the saves of the changes.
func TestCleanerLeavesChangedFile(t *testing.T) {
	_, c, obj := cacheAfterRestart(t, false, len(original))
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	for i := range int64(2 * saveBurst) { // the last ones are not saved yet
		_, err := item.WriteAt([]byte("n"), 500+2*i)
		require.NoError(t, err)
	}
	item.mu.Lock()
	saves := item.saves
	item.savedRead = 0
	item.mu.Unlock()
	c.clean(false)
	item.mu.Lock()
	assert.Equal(t, saves, item.saves)
	item.mu.Unlock()
	require.NoError(t, item.Close(nil))
}
