package downloaders

import (
	"context"
	"fmt"
	"io"
	"slices"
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
// the starts of the requests since its last call, and how many of them at most
// waited for an answer at the same time.
func inFilm(t *testing.T, streams int, fn func(item *testItem, dls *Downloaders, asked func() (starts []int64, together int))) {
	_ = pool.Global() // the shared pool must not belong to a test bubble
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var starts []int64
		var waiting, together int
		item, dls := newScripted(t, 128*mib, streams, func(_ context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			mu.Lock()
			starts = append(starts, start)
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
		fn(item, dls, func() ([]int64, int) {
			mu.Lock()
			defer mu.Unlock()
			defer func() { starts, together = nil, 0 }()
			return starts, together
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
			inFilm(t, streams, func(item *testItem, dls *Downloaders, asked func() ([]int64, int)) {
				read := func(from, to int64) {
					for pos := from; pos < to; pos += 128 * 1024 {
						require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: 128 * 1024}))
					}
				}
				const look = 5*mib + 100
				read(look, look+128*1024)
				full := int64(32 * mib)
				if streams > 1 {
					full += buffer
				}
				assert.LessOrEqual(t, item.ahead(look), buffer+6*mib, "a short look")
				assert.GreaterOrEqual(t, item.ahead(look), buffer, "a short look")
				starts, _ := asked()
				assert.EqualValues(t, look, slices.Min(starts), "a request starts where the reader waits")
				if streams > 1 {
					assert.LessOrEqual(t, len(starts), 5, "requests for a short look")
				}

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
	inFilm(t, 4, func(item *testItem, dls *Downloaders, _ func() ([]int64, int)) {
		dls.opt.ReadAhead = 0
		for pos := int64(0); pos < 16*mib; pos += 128 * 1024 {
			require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: 128 * 1024}))
		}
		assert.GreaterOrEqual(t, item.ahead(16*mib), buffer)
		assert.LessOrEqual(t, item.ahead(16*mib), buffer+4*mib)
	})
}

// After a jump the download of the old place must not keep its share of a full
// line from the reader who waits at the new one.
func TestAbandonedReadAheadMakesRoom(t *testing.T) {
	const jump = 64 * mib
	for _, streams := range []int{0, 4} {
		t.Run(fmt.Sprintf("%d streams", streams), func(t *testing.T) {
			_ = pool.Global()
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				var end int64 // of what was asked for or, with one stream, arrived at the old place
				item, dls := newScripted(t, 128*mib, streams, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
					if start >= jump {
						select {
						case <-time.After(15 * time.Second):
						case <-ctx.Done():
						}
						return io.NopCloser(in), ctx.Err()
					}
					if streams > 1 {
						mu.Lock()
						end = max(end, start+4*mib)
						mu.Unlock()
					}
					return io.NopCloser(readerFunc(func(p []byte) (int, error) { // 1 MiB/s
						n, err := in.Read(p[:min(len(p), 64*1024)])
						time.Sleep(time.Second / 16)
						if streams <= 1 {
							mu.Lock()
							end += int64(n)
							mu.Unlock()
						}
						return n, err
					})), nil
				})
				dls.opt.ReadAhead = 56 * mib
				asked := func() int64 {
					mu.Lock()
					defer mu.Unlock()
					return end
				}
				old := ranges.Range{Pos: 0, Size: 15 * mib}
				require.NoError(t, dls.Download(old))
				jumped := download(dls, ranges.Range{Pos: jump, Size: 4096})

				time.Sleep(2 * time.Second)
				before, more := asked(), int64(4*mib) // it only stops with a chunk in hand
				if streams <= 1 {
					more = int64(fs.GetConfig(t.Context()).BufferSize) // it still fills up
				}
				require.Less(t, before+more, int64(56*mib), "the test needs read ahead that is left")
				time.Sleep(10 * time.Second)
				assert.LessOrEqual(t, asked(), before+more, "asked for more at the old place while a reader waits")
				if streams > 1 {
					assert.True(t, item.HasRange(ranges.Range{Pos: 0, Size: before}), "what was asked for is kept")
				}

				// Its reader comes back, while the other one still waits.
				before = asked()
				require.NoError(t, dls.Download(ranges.Range{Pos: before, Size: 4096}))
				assert.Greater(t, asked(), before)
				require.NoError(t, <-jumped)
				require.NoError(t, dls.Close(nil))
			})
		})
	}
}
