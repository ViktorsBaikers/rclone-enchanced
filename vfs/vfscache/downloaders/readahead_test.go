package downloaders

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscommon"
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
		item, dls := newScripted(t, 128*mib, streams, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			mu.Lock()
			starts = append(starts, start)
			waiting++
			together = max(together, waiting)
			mu.Unlock()
			select { // the clock stands still while a close waits for this with a mutex
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
			mu.Lock()
			waiting--
			mu.Unlock()
			return io.NopCloser(in), ctx.Err()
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

// Without --vfs-read-ahead the buffer is what lies between a film and a slow
// source, and the streams of a long read come on top: if they had to fit into
// it, they could only start when the reader has caught up.
func TestBufferSizeIsReadAheadForParallelStreams(t *testing.T) {
	const streams = 4
	buffer := int64(fs.GetConfig(context.Background()).BufferSize)
	inFilm(t, streams, func(item *testItem, dls *Downloaders, _ func() ([]int64, int)) {
		dls.opt.ReadAhead = 0
		read := func(from, to int64) {
			for pos := from; pos < to; pos += 128 * 1024 {
				require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: 128 * 1024}))
			}
		}
		read(0, mib)
		assert.GreaterOrEqual(t, item.ahead(mib), buffer-mib, "a short look")
		assert.LessOrEqual(t, item.ahead(mib), buffer+4*mib, "a short look")

		read(mib, 16*mib)
		assert.GreaterOrEqual(t, item.ahead(16*mib), buffer+streams*4*mib, "a long read")
		assert.LessOrEqual(t, item.ahead(16*mib), buffer+(streams+1)*4*mib, "a long read")
	})
}

// All streams work from the first read on, also if they are more than fit into
// --buffer-size.
func TestAllStreamsFromTheFirstRead(t *testing.T) {
	ci := fs.GetConfig(context.Background())
	defer func(size fs.SizeSuffix) { ci.BufferSize = size }(ci.BufferSize)
	for _, ci.BufferSize = range []fs.SizeSuffix{0, 16 * mib} {
		for _, streams := range []int{2, 4, 16} {
			t.Run(fmt.Sprintf("%d streams/buffer %v", streams, ci.BufferSize), func(t *testing.T) {
				inFilm(t, streams, func(item *testItem, dls *Downloaders, asked func() ([]int64, int)) {
					dls.opt.ReadAhead = 0
					require.NoError(t, dls.Download(ranges.Range{Pos: 0, Size: 128 * 1024}))
					item.ahead(0)
					starts, together := asked()
					assert.Equal(t, streams, together)
					assert.LessOrEqual(t, len(starts), max(streams, int(ci.BufferSize/(4*mib)))+1)
				})
			})
		}
	}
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
						case <-time.After(20 * time.Second):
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

				time.Sleep(makeRoomAfter + time.Second)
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

// A player reads in bursts. Its pauses must not cost it more than half of the read
// ahead, which it needs when the line breaks, only because somebody else reads the
// same film.
func TestPauseOfAPlayerIsNotAbandoned(t *testing.T) {
	const jump, burst = 200 * mib, 24 * mib
	_ = pool.Global()
	synctest.Test(t, func(t *testing.T) {
		item, dls := newScripted(t, 256*mib, 4, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start >= jump {
				return io.NopCloser(slow(ctx, in)), nil
			}
			return io.NopCloser(readerFunc(func(p []byte) (int, error) { // 4 MiB/s
				time.Sleep(time.Second / 64)
				return in.Read(p[:min(len(p), 64*1024)])
			})), nil
		})
		dls.opt.ReadAhead = 64 * mib
		other := download(dls, ranges.Range{Pos: jump, Size: 256 * 1024}) // takes 64 s
		var inHand int64
		for pos := int64(0); pos < 4*burst; pos += burst {
			require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: burst}))
			time.Sleep(4 * time.Second)
			inHand = item.FindMissing(ranges.Range{Pos: pos + burst, Size: 96 * mib}).Pos - pos - burst
		}
		assert.GreaterOrEqual(t, inHand, int64(dls.opt.ReadAhead)/2)
		require.NoError(t, <-other)
		require.NoError(t, dls.Close(nil))
	})
}

// A place with at least half of its read ahead in hand makes room at once, so that
// a jump on a full line gets the line. One with less keeps on for the time of a
// pause, as does any without --vfs-read-ahead.
func TestFullReadAheadMakesRoomSooner(t *testing.T) {
	for _, test := range []struct {
		ahead, inHand int64
		makesRoom     bool
	}{{64 * mib, 32 * mib, true}, {64 * mib, 32*mib - 1, false}, {0, 32 * mib, false}} {
		synctest.Test(t, func(t *testing.T) {
			_, dls := newScripted(t, 256*mib, 0, nil)
			dls.opt.ReadAhead = fs.SizeSuffix(test.ahead)
			dl := &downloader{dls: dls, kick: make(chan struct{}, 1), offset: 8*mib + test.inHand}
			dl.setRange(ranges.Range{Pos: 0, Size: 200 * mib}, 8*mib)
			full := dl.maxOffset
			time.Sleep(makeRoomFullAfter - 1)
			dl.makeRoom()
			assert.Equal(t, full, dl.maxOffset, "a short pause")
			time.Sleep(time.Nanosecond)
			dl.makeRoom()
			assert.Equal(t, test.makesRoom, dl.maxOffset < full, "%+v", test)
			time.Sleep(makeRoomAfter)
			dl.makeRoom()
			assert.Less(t, dl.maxOffset, full, "a long pause")
			require.NoError(t, dls.Close(nil))
		})
	}
}

// A download far into the file has nothing in hand when it begins.
func TestNewDownloadHasNothingInHand(t *testing.T) {
	const pos = 128 * mib
	synctest.Test(t, func(t *testing.T) {
		_, dls := newScripted(t, 256*mib, 4, func(ctx context.Context, _ int64, _ io.Reader) (io.ReadCloser, error) {
			return io.NopCloser(silence(ctx)), nil
		})
		dls.opt.ReadAhead = 64 * mib
		require.NoError(t, dls.EnsureDownloader(ranges.Range{Pos: pos, Size: mib}))
		dls.mu.Lock()
		assert.Equal(t, int64(pos+mib), dls.dls[0].read)
		dls.mu.Unlock()
		require.NoError(t, dls.Close(nil))
	})
}

// A download which is held back for a reader elsewhere gets no bytes for as long
// as that takes. That is not a silent source: it costs no error, no new request,
// and its own reader goes on where it was.
func TestHeldBackIsNotSilent(t *testing.T) {
	const jump, begun = 96 * mib, 2 * time.Second
	_ = pool.Global()
	type parts struct {
		dls                     *Downloaders
		opens                   *atomic.Int32 // at the old place
		died, silent, jumpQuiet *atomic.Bool
		back                    ranges.Range // the next one of the reader held back
		jumped                  <-chan error
	}
	// idle is how long a downloader lives which has nothing to do
	run := func(name string, idle time.Duration, fn func(t *testing.T, p parts)) {
		for _, streams := range []int{0, 4} {
			t.Run(fmt.Sprintf("%s/%d streams/idle %v", name, streams, idle), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := parts{opens: new(atomic.Int32), died: new(atomic.Bool), silent: new(atomic.Bool), jumpQuiet: new(atomic.Bool)}
					item, dls := newScripted(t, 128*mib, streams, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
						if start >= jump {
							trickle, quiet := slow(ctx, in), silence(ctx)
							return io.NopCloser(readerFunc(func(b []byte) (int, error) {
								if p.jumpQuiet.Load() {
									return quiet.Read(b)
								}
								return trickle.Read(b)
							})), nil
						}
						p.opens.Add(1)
						old := !p.died.Load()
						return io.NopCloser(readerFunc(func(b []byte) (int, error) { // 1 MiB/s
							select {
							case <-time.After(time.Second / 16):
							case <-ctx.Done():
								return 0, ctx.Err()
							}
							if p.silent.Load() {
								return silence(ctx).Read(b)
							}
							if old && p.died.Load() {
								return 0, errors.New("connection reset by peer")
							}
							return in.Read(b[:min(len(b), 64*1024)])
						})), nil
					})
					dls.opt.ReadAhead = 64 * mib
					dls.opt.DownloaderIdleTime = fs.Duration(idle)
					p.dls = dls
					require.NoError(t, dls.Download(ranges.Range{Pos: 0, Size: 15 * mib}))
					p.jumped = download(dls, ranges.Range{Pos: jump, Size: 2 * mib}) // takes 512 s
					time.Sleep(begun + 60*time.Second)                               // all that was asked for is there
					p.back = item.FindMissing(ranges.Range{Pos: 0, Size: 64 * mib})
					require.Less(t, p.back.Pos, int64(64*mib), "it was not held back")
					fn(t, p)
					require.NoError(t, dls.Close(nil))
				})
			})
		}
	}
	for _, idle := range []time.Duration{time.Duration(vfscommon.Opt.DownloaderIdleTime), time.Hour} {
		run("comes back", idle, func(t *testing.T, p parts) {
			opens := p.opens.Load()
			time.Sleep(5 * time.Minute)
			assert.Equal(t, opens, p.opens.Load(), "asked for the old place again")
			p.dls.mu.Lock()
			assert.Zero(t, p.dls.errorCount)
			for _, dl := range p.dls.dls {
				assert.NoError(t, dl.ctx.Err(), "taken for silent")
			}
			p.dls.mu.Unlock()
			assert.Nil(t, p.dls.sourceErr.Load())

			began := time.Now()
			require.NoError(t, p.dls.Download(ranges.Range{Pos: p.back.Pos, Size: 64 * 1024}))
			assert.LessOrEqual(t, time.Since(began), time.Second, "goes on at once")

			p.silent.Store(true) // from now on nothing arrives
			began = time.Now()
			require.Error(t, p.dls.Download(ranges.Range{Pos: p.back.Pos + 24*mib, Size: 64 * 1024}))
			assert.GreaterOrEqual(t, time.Since(began), stallLimit-time.Second)
			assert.LessOrEqual(t, time.Since(began), stallLimit+backgroundKickerInterval)
			require.NoError(t, <-p.jumped)
		})
		run("silent elsewhere", idle, func(t *testing.T, p parts) {
			opens := p.opens.Load()
			p.jumpQuiet.Store(true)
			began := time.Now()
			require.Error(t, <-p.jumped)
			assert.LessOrEqual(t, time.Since(began), stallLimit+backgroundKickerInterval)
			assert.Equal(t, opens, p.opens.Load(), "asked for the old place again")
		})
		run("connection died", idle, func(t *testing.T, p parts) {
			opens := p.opens.Load()
			p.died.Store(true)
			time.Sleep(5 * time.Minute)
			assert.Equal(t, opens, p.opens.Load(), "asked for the old place again")
			began := time.Now()
			require.NoError(t, p.dls.Download(ranges.Range{Pos: p.back.Pos, Size: 24 * mib}))
			assert.LessOrEqual(t, time.Since(began), 30*time.Second)
			assert.Greater(t, p.opens.Load(), opens)
			require.NoError(t, <-p.jumped)
		})
	}
}

// Once nobody has the file open, what was asked for still arrives, but no more is
// asked for, until somebody reads again.
func TestPauseEndsTheReadAhead(t *testing.T) {
	const read, window = 15 * mib, 56 * mib
	_ = pool.Global()
	for _, streams := range []int{0, 4} {
		for name, then := range map[string]func(t *testing.T, dls *Downloaders, ahead func() int64){
			"nobody comes back": func(t *testing.T, dls *Downloaders, ahead func() int64) {
				before := ahead()
				dls.Pause(time.Now())
				more := int64(4 * mib) // it may be about to ask
				if streams <= 1 {
					more = int64(fs.GetConfig(t.Context()).BufferSize) // it still fills up
				}
				require.Less(t, before+more, int64(window), "the test needs read ahead that is left")
				time.Sleep(time.Minute)
				assert.LessOrEqual(t, ahead(), before+more)
				assert.True(t, dls.item.HasRange(ranges.Range{Pos: 0, Size: before}), "what was asked for is kept")
			},
			"a reader comes back": func(t *testing.T, dls *Downloaders, ahead func() int64) {
				dls.Pause(time.Now())
				time.Sleep(4 * time.Second)
				require.NoError(t, dls.Download(ranges.Range{Pos: read, Size: mib}))
				time.Sleep(time.Minute)
				assert.GreaterOrEqual(t, ahead(), int64(read+window))
			},
			"a reader was back before the pause": func(t *testing.T, dls *Downloaders, ahead func() int64) {
				closed := time.Now()
				time.Sleep(time.Nanosecond)
				require.NoError(t, dls.Download(ranges.Range{Pos: 0, Size: read}))
				dls.Pause(closed)
				time.Sleep(time.Minute)
				assert.GreaterOrEqual(t, ahead(), int64(window))
			},
			"opened for each piece": func(t *testing.T, dls *Downloaders, ahead func() int64) {
				const pieces = 10 * mib
				for pos := int64(read); pos < read+pieces; pos += mib {
					dls.Pause(time.Now())
					time.Sleep(time.Millisecond)
					require.NoError(t, dls.Download(ranges.Range{Pos: pos, Size: mib}))
				}
				dls.Pause(time.Now())
				time.Sleep(2 * time.Minute)
				assert.GreaterOrEqual(t, ahead(), int64(read+pieces+window))
			},
			"a reader still waits": func(t *testing.T, dls *Downloaders, _ func() int64) {
				waits := download(dls, ranges.Range{Pos: read, Size: 40 * mib})
				time.Sleep(time.Second)
				dls.Pause(time.Now())
				require.NoError(t, waitFor(t, waits, time.Minute, "read"))
			},
			"the downloaders are closed": func(t *testing.T, dls *Downloaders, _ func() int64) {
				require.NoError(t, dls.Close(nil))
				dls.Pause(time.Now())
			},
		} {
			t.Run(fmt.Sprintf("%s/%d streams", name, streams), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var end atomic.Int64 // of what was asked for or, with one stream, arrived
					_, dls := newScripted(t, 128*mib, streams, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
						for old := end.Load(); streams > 1 && old < start+4*mib && !end.CompareAndSwap(old, start+4*mib); {
							old = end.Load()
						}
						return io.NopCloser(readerFunc(func(p []byte) (int, error) { // 1 MiB/s
							select {
							case <-time.After(time.Second / 16):
							case <-ctx.Done(): // the close waits for us with a lock, which stops the time here
								return 0, ctx.Err()
							}
							n, err := in.Read(p[:min(len(p), 64*1024)])
							if streams <= 1 {
								end.Add(int64(n))
							}
							return n, err
						})), nil
					})
					dls.opt.ReadAhead = window
					dls.opt.DownloaderIdleTime = fs.Duration(time.Hour)
					require.NoError(t, dls.Download(ranges.Range{Pos: 0, Size: read}))
					then(t, dls, end.Load)
					require.NoError(t, dls.Close(nil))
				})
			})
		}
	}
}

// A downloader that waits for a reader has asked for nothing that it would throw
// away if nobody comes: the next read goes on where the cache ends.
func TestNothingIsAskedForTwice(t *testing.T) {
	const look = 5*mib + 100
	for _, streams := range []int{2, 4} {
		t.Run(fmt.Sprintf("%d streams", streams), func(t *testing.T) {
			inFilm(t, streams, func(item *testItem, dls *Downloaders, asked func() ([]int64, int)) {
				require.NoError(t, dls.Download(ranges.Range{Pos: look, Size: 128 * 1024}))
				least := max(int64(fs.GetConfig(context.Background()).BufferSize), int64(streams)*4*mib)
				assert.Equal(t, (look+128*1024+least)/(4*mib)*4*mib+4*mib, look+item.ahead(look), "a short look")
				all, _ := asked()
				for pos := int64(look); pos < item.size; pos += 40 * mib {
					// The player reads in bursts, between which the downloader ends.
					for p := pos; p < min(pos+40*mib, item.size); p += 128 * 1024 {
						require.NoError(t, dls.Download(ranges.Range{Pos: p, Size: 128 * 1024}))
					}
					item.ahead(pos)
					starts, _ := asked()
					all = append(all, starts...)
				}
				slices.Sort(all)
				want := []int64{look}
				for pos := int64(8 * mib); pos < item.size; pos += 4 * mib {
					want = append(want, pos)
				}
				assert.Equal(t, want, all)
			})
		})
	}
}

// A read which waits when its file is closed, or which comes back within one tick
// of the clock, does not wait for the ticker.
func TestPauseWhileAReadWaits(t *testing.T) {
	for _, streams := range []int{0, 2, 4} {
		inFilm(t, streams, func(_ *testItem, dls *Downloaders, _ func() ([]int64, int)) {
			for _, pos := range []int64{0, 64 * mib} {
				start := time.Now()
				waits := download(dls, ranges.Range{Pos: pos, Size: 13 * mib})
				synctest.Wait()
				dls.Pause(time.Now())
				require.NoError(t, <-waits)
				assert.Less(t, time.Since(start), time.Second, "%d streams at %d", streams, pos)
			}
		})
	}
}

// A file that is closed before the first request for it is not loaded to its end.
func TestPauseBeforeTheFirstRequest(t *testing.T) {
	inFilm(t, 4, func(item *testItem, dls *Downloaders, asked func() ([]int64, int)) {
		require.NoError(t, dls.EnsureDownloader(ranges.Range{Pos: 0, Size: mib}))
		dls.Pause(time.Now())
		item.ahead(0)
		starts, _ := asked()
		assert.LessOrEqual(t, len(starts), 4)
	})
}
