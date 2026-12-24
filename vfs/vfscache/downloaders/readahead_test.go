package downloaders

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// inFilm runs fn with a film of 128 MiB and --vfs-read-ahead 32M. asked returns
// how many requests came since its last call, and how many of them at most
// waited for an answer at the same time.
func inFilm(t *testing.T, streams int, fn func(item *testItem, dls *Downloaders, asked func() (requests, together int))) {
	_ = pool.Global() // the shared pool must not belong to a test bubble
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var requests, waiting, together int
		item, dls := newScripted(t, 128*mib, streams, func(_ context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
			mu.Lock()
			requests++
			waiting++
			together = max(together, waiting)
			mu.Unlock()
			time.Sleep(50 * time.Millisecond)
			mu.Lock()
			waiting--
			mu.Unlock()
			return io.NopCloser(in), nil
		})
		dls.opt.ReadAhead = 32 * mib
		fn(item, dls, func() (int, int) {
			mu.Lock()
			defer mu.Unlock()
			defer func() { requests, together = 0, 0 }()
			return requests, together
		})
		require.NoError(t, dls.Close(nil))
	})
}

// ahead returns how much is present from pos on, once nothing more arrives.
func (item *testItem) ahead(pos int64) int64 {
	time.Sleep(20 * time.Second)
	return item.FindMissing(ranges.Range{Pos: pos, Size: item.size - pos}).Pos - pos
}

func TestReadAheadGrowsWithTheRead(t *testing.T) {
	buffer := int64(fs.GetConfig(context.Background()).BufferSize)
	for _, streams := range []int{0, 4} {
		t.Run(fmt.Sprintf("%d streams", streams), func(t *testing.T) {
			inFilm(t, streams, func(item *testItem, dls *Downloaders, asked func() (int, int)) {
				read := func(from, to int64) {
					for pos := from; pos < to; pos += 128 * 1024 {
						require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: 128 * 1024}))
					}
				}
				const look = 5*mib + 100
				read(look, look+128*1024)
				full, short := int64(32*mib), 6*mib+buffer
				if streams > 1 {
					full, short = full+buffer, short-buffer
					requests, _ := asked()
					assert.LessOrEqual(t, requests, 2, "requests for a short look")
				}
				assert.LessOrEqual(t, item.ahead(look), short, "a short look")

				read(look, look+14*mib)
				assert.GreaterOrEqual(t, item.ahead(look+14*mib), full, "a long read")
				_, together := asked()
				assert.GreaterOrEqual(t, together, streams, "streams of a long read")

				// The downloader has ended, but the cache still knows how much was read.
				read(look+14*mib, look+15*mib)
				assert.GreaterOrEqual(t, item.ahead(look+15*mib), full, "after a pause")
			})
		})
	}
}

// Without --vfs-read-ahead the buffer is what lies between a film and a slow source.
func TestBufferSizeIsReadAheadForParallelStreams(t *testing.T) {
	buffer := int64(fs.GetConfig(context.Background()).BufferSize)
	inFilm(t, 4, func(item *testItem, dls *Downloaders, _ func() (int, int)) {
		dls.opt.ReadAhead = 0
		for pos := int64(0); pos < 16*mib; pos += 128 * 1024 {
			require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: 128 * 1024}))
		}
		assert.GreaterOrEqual(t, item.ahead(16*mib), buffer)
		assert.LessOrEqual(t, item.ahead(16*mib), buffer+4*mib)
	})
}
