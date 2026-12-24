package downloaders

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/lib/readers"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const mib = 1024 * 1024

// scriptedObject is a file whose content requests are answered by open. in
// has the right bytes of the range which starts at start.
type scriptedObject struct {
	fs.Object
	open func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error)
}

func (o *scriptedObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	start, limit := int64(0), int64(-1)
	for _, option := range options {
		if r, ok := option.(*fs.RangeOption); ok {
			start, limit = r.Decode(o.Size())
		}
	}
	in := readers.NewPatternReader(o.Size())
	if _, err := in.Seek(start, io.SeekStart); err != nil {
		return nil, err
	}
	if limit < 0 {
		limit = o.Size() - start
	}
	return o.open(ctx, start, io.LimitReader(in, limit))
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// silence is a connection on which nothing arrives.
func silence(ctx context.Context) io.Reader {
	return readerFunc(func([]byte) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	})
}

// slow is a connection on which 4 KiB arrive each second.
func slow(ctx context.Context, in io.Reader) io.Reader {
	return readerFunc(func(p []byte) (int, error) {
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		return in.Read(p[:min(len(p), 4096)])
	})
}

func newScripted(t *testing.T, size int64, streams int, open func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error)) (*testItem, *Downloaders) {
	t.Helper()
	item := &testItem{t: t, size: size}
	opt := vfscommon.Opt
	opt.ReadAhead = 0
	opt.ChunkSize, opt.ChunkStreams = 4*mib, streams
	src := &scriptedObject{Object: mockobject.New("film").WithContent(make([]byte, size), mockobject.SeekModeNone), open: open}
	return item, New(context.Background(), item, &opt, "film", src)
}

type slowCloser struct {
	io.Reader
	closing, release chan struct{}
}

func (c slowCloser) Close() error {
	close(c.closing)
	<-c.release
	return nil
}

// download starts a Download and returns its result.
func download(dls *Downloaders, r ranges.Range) <-chan error {
	done := make(chan error, 1)
	go func() { done <- dls.Download(r) }()
	return done
}

func waitFor[T any](t *testing.T, c <-chan T, limit time.Duration, what string) (v T) {
	t.Helper()
	select {
	case v = <-c:
	case <-time.After(limit):
		t.Fatalf("%s: still waiting after %v", what, limit)
	}
	return v
}

// A failure counts, also if closing the downloader lasts so long that the
// periodic kick comes first.
func TestFailureCountsWhenCloseIsSlow(t *testing.T) {
	closing, release, retried := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var opens atomic.Int32
	_, dls := newScripted(t, 8*mib, 0, func(ctx context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
		if opens.Add(1) > 1 {
			if opens.Load() == 2 {
				close(retried)
			}
			return io.NopCloser(silence(ctx)), nil
		}
		boom := readerFunc(func([]byte) (int, error) { return 0, errors.New("boom") })
		return slowCloser{boom, closing, release}, nil
	})
	done := download(dls, ranges.Range{Pos: 0, Size: 1024})
	waitFor(t, closing, 10*time.Second, "first failure")
	kicked := make(chan struct{})
	go func() {
		defer close(kicked)
		_ = dls.kickWaiters()
	}()
	require.Eventually(t, func() bool {
		if dls.mu.TryLock() {
			dls.mu.Unlock()
			return false
		}
		return true
	}, 10*time.Second, time.Millisecond, "the kick has to wait for the close")
	close(release)
	waitFor(t, kicked, 10*time.Second, "kick")
	waitFor(t, retried, 10*time.Second, "retry")
	dls.mu.Lock()
	assert.Equal(t, 1, dls.errorCount)
	dls.mu.Unlock()
	require.NoError(t, dls.Close(nil))
	require.ErrorIs(t, waitFor(t, done, 10*time.Second, "download"), ErrClosed)
}

// While a downloader that timed out waits for its source, the part of the
// file which is there stays readable.
func TestPauseBeforeSilentPart(t *testing.T) {
	item, dls := newScripted(t, 64*mib, 4, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
		if start >= 4*mib {
			in = silence(ctx)
		}
		return io.NopCloser(in), nil
	})
	dls.opt.DownloaderIdleTime = fs.Duration(20 * time.Millisecond)
	present := ranges.Range{Pos: 0, Size: 1024}
	require.NoError(t, waitFor(t, download(dls, present), 10*time.Second, "download"))
	require.True(t, item.HasRange(present))
	time.Sleep(200 * time.Millisecond)
	ensured := make(chan error, 1)
	go func() { ensured <- dls.EnsureDownloader(present) }()
	require.NoError(t, waitFor(t, ensured, 2*time.Second, "read of a cached part"))
	require.NoError(t, dls.Close(nil))
}

// Reads, time-outs and the end of the downloaders at any moment: run with -race.
func TestStopRaces(t *testing.T) {
	for round := range 12 {
		item, dls := newScripted(t, 16*mib, 4*(round%2), func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			return io.NopCloser(readerFunc(func(p []byte) (int, error) {
				time.Sleep(time.Duration(start/mib%5) * time.Millisecond)
				return in.Read(p)
			})), nil
		})
		dls.opt.ChunkSize = mib
		dls.opt.DownloaderIdleTime = fs.Duration(round%4) * fs.Duration(time.Millisecond)
		var wg sync.WaitGroup
		for reader := range int64(4) {
			wg.Go(func() {
				for i := range int64(7) {
					r := ranges.Range{Pos: (reader*3 + i) * mib, Size: 4096}
					if err := dls.Download(r); err != nil {
						assert.ErrorIs(t, err, ErrClosed)
						return
					}
					assert.True(t, item.HasRange(r))
					_ = dls.EnsureDownloader(ranges.Range{Pos: 0, Size: 1024})
				}
			})
		}
		if round%3 != 0 {
			time.Sleep(time.Duration(5*round) * time.Millisecond)
			assert.NoError(t, dls.Close(nil))
		}
		ended := make(chan struct{})
		go func() { wg.Wait(); close(ended) }()
		waitFor(t, ended, 3*time.Minute, "readers")
		if round%3 == 0 {
			assert.NoError(t, dls.Close(nil))
		}
	}
}

// The range can arrive between the look of the caller and its Download. No
// downloader starts then, and nothing would wake the caller for up to 5 s.
func TestDownloadOfPresentRangeReturnsAtOnce(t *testing.T) {
	item, dls := newScripted(t, 8*mib, 0, func(context.Context, int64, io.Reader) (io.ReadCloser, error) {
		return nil, errors.New("nothing to download")
	})
	item.rs.Insert(ranges.Range{Pos: 0, Size: 8 * mib})
	start := time.Now()
	require.NoError(t, waitFor(t, download(dls, ranges.Range{Pos: 0, Size: 1024}), 10*time.Second, "download"))
	assert.Less(t, time.Since(start), time.Second)
	require.NoError(t, dls.Close(nil))
}

// A read ends with an error if no byte arrives for it for stallLimit, however
// the source fails, and not before.
func TestStall(t *testing.T) {
	_ = pool.Global() // the shared pool must not belong to a test bubble
	type opener = func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error)
	body := func(in io.Reader) (io.ReadCloser, error) { return io.NopCloser(in), nil }
	refuse := func(after time.Duration) opener {
		return func(ctx context.Context, _ int64, _ io.Reader) (io.ReadCloser, error) {
			select {
			case <-time.After(after):
				return nil, errors.New("boom")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	first := ranges.Range{Pos: 0, Size: mib}
	for _, test := range []struct {
		name    string
		open    opener
		streams []int
		read    ranges.Range
		other   int64  // another reader which reads on from here, if not 0
		message string // of the error, or "" if the read has to work
	}{
		{name: "no answer", open: func(ctx context.Context, _ int64, _ io.Reader) (io.ReadCloser, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}, read: first, message: "no data"},
		{name: "headers only", open: func(ctx context.Context, _ int64, _ io.Reader) (io.ReadCloser, error) {
			return body(silence(ctx))
		}, read: first, message: "no data"},
		{name: "half", open: func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start > 0 {
				return body(silence(ctx))
			}
			return body(io.MultiReader(io.LimitReader(in, mib/2), silence(ctx)))
		}, read: first, message: "no data"},
		{name: "refused for long", open: refuse(30 * time.Second), read: first, message: "boom"},
		{name: "4 KiB/s", open: func(ctx context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
			return body(slow(ctx, in))
		}, read: first},
		{name: "many parts at 4 KiB/s", open: func(ctx context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
			return body(slow(ctx, in))
		}, read: ranges.Range{Pos: 0, Size: 9 * mib}, streams: []int{4}},
		{name: "refused quickly", open: refuse(9 * time.Second), read: first, message: "boom"},
		{name: "only later parts arrive", open: func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start < 4*mib {
				in = silence(ctx)
			}
			return body(slow(ctx, in))
		}, read: first, streams: []int{4}, message: "no data"},
		{name: "only later parts arrive for the whole file", open: func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start < 4*mib {
				in = silence(ctx)
			}
			return body(slow(ctx, in))
		}, read: ranges.Range{Pos: 0, Size: 64 * mib}, streams: []int{4}, message: "no data"},
		{name: "only another reader gets data", open: func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start < 32*mib {
				in = silence(ctx)
			}
			return body(slow(ctx, in))
		}, read: first, other: 32 * mib, message: "no data"},
	} {
		if test.streams == nil {
			test.streams = []int{0, 4}
		}
		for _, streams := range test.streams {
			t.Run(fmt.Sprintf("%s/%d streams", test.name, streams), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var back atomic.Bool
					item, dls := newScripted(t, 64*mib, streams, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
						if back.Load() {
							return body(in)
						}
						return test.open(ctx, start, in)
					})
					defer func() { require.NoError(t, dls.Close(nil)) }()
					if test.other != 0 {
						go func() { _ = dls.Download(ranges.Range{Pos: test.other, Size: 16 * mib}) }()
					}
					start := time.Now()
					err := waitFor(t, download(dls, test.read), 24*time.Hour, "read")
					if test.message == "" {
						require.NoError(t, err)
						assert.True(t, item.HasRange(test.read))
						return
					}
					require.ErrorContains(t, err, test.message)
					assert.GreaterOrEqual(t, time.Since(start), stallLimit)
					assert.LessOrEqual(t, time.Since(start), stallLimit+backgroundKickerInterval)

					back.Store(true)
					start = time.Now()
					require.NoError(t, waitFor(t, download(dls, first), time.Hour, "read after the source is back"))
					assert.Less(t, time.Since(start), time.Second)
				})
			})
		}
	}
}

// A reader that --bwlimit holds back is not waiting for the source.
func TestBandwidthLimitIsNoStall(t *testing.T) {
	_ = pool.Global()
	synctest.Test(t, func(t *testing.T) {
		accounting.TokenBucket.SetBwLimit(fs.BwPair{Tx: 8 * 1024, Rx: 8 * 1024})
		defer accounting.TokenBucket.SetBwLimit(fs.BwPair{Tx: -1, Rx: -1})
		_, dls := newScripted(t, 64*mib, 4, func(_ context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
			return io.NopCloser(in), nil
		})
		start := time.Now()
		require.NoError(t, waitFor(t, download(dls, ranges.Range{Pos: 0, Size: 3 * mib}), time.Hour, "read"))
		assert.Greater(t, time.Since(start), 2*stallLimit)
		require.NoError(t, dls.Close(nil))
	})
}

// Nor is one whose bytes are in memory and wait for --bwlimit or the disk,
// although another request gets no answer.
func TestSlowWriteBesideSilentRequestIsNoStall(t *testing.T) {
	_ = pool.Global()
	synctest.Test(t, func(t *testing.T) {
		accounting.TokenBucket.SetBwLimit(fs.BwPair{Tx: 8 * 1024, Rx: 8 * 1024})
		defer accounting.TokenBucket.SetBwLimit(fs.BwPair{Tx: -1, Rx: -1})
		_, dls := newScripted(t, 64*mib, 4, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start >= 4*mib {
				in = silence(ctx)
			}
			return io.NopCloser(in), nil
		})
		defer func() { require.NoError(t, dls.Close(nil)) }()
		require.NoError(t, waitFor(t, download(dls, ranges.Range{Pos: 0, Size: 3 * mib}), time.Hour, "read"))
	})
}

// A read ahead whose connection died while nobody read does not cost the next
// reader an error.
func TestSilentReadAheadIsReplaced(t *testing.T) {
	_ = pool.Global()
	for _, streams := range []int{0, 4} {
		for _, pause := range []time.Duration{0, 10 * time.Second, 50 * time.Second, 5 * time.Minute, time.Hour} {
			t.Run(fmt.Sprintf("%d streams/%v", streams, pause), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					_, dls := newScripted(t, 64*mib, streams, func(ctx context.Context, from int64, in io.Reader) (io.ReadCloser, error) {
						if time.Since(start) < 5*time.Second {
							in = io.MultiReader(io.LimitReader(in, max(0, 8*mib-from)), silence(ctx))
						}
						return io.NopCloser(in), nil
					})
					defer func() { require.NoError(t, dls.Close(nil)) }()
					dls.opt.ReadAhead = 32 * mib
					require.NoError(t, waitFor(t, download(dls, ranges.Range{Pos: 0, Size: mib}), time.Minute, "read"))
					time.Sleep(6*time.Second + pause)
					began := time.Now()
					require.NoError(t, waitFor(t, download(dls, ranges.Range{Pos: 8 * mib, Size: mib}), time.Hour, "read after the pause"))
					assert.LessOrEqual(t, time.Since(began), max(time.Second, stallLimit+backgroundKickerInterval-pause))
				})
			})
		}
	}
}

// A silent part before the one a reader waits for holds it up too, as the
// downloader writes in order.
func TestSilentPartBeforeTheReader(t *testing.T) {
	_ = pool.Global()
	synctest.Test(t, func(t *testing.T) {
		_, dls := newScripted(t, 64*mib, 4, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
			if start < 4*mib {
				in = silence(ctx)
			}
			return io.NopCloser(slow(ctx, in)), nil
		})
		require.NoError(t, dls.EnsureDownloader(ranges.Range{Pos: 0, Size: mib}))
		start := time.Now()
		_ = waitFor(t, download(dls, ranges.Range{Pos: 4 * mib, Size: 64 * 1024}), time.Hour, "read")
		assert.LessOrEqual(t, time.Since(start), stallLimit+backgroundKickerInterval)
		require.NoError(t, dls.Close(nil))
	})
}

// errorLines counts the lines which were logged as an error.
var errorLines atomic.Int32

// slowLines gets the lines about reads that waited for long.
var slowLines = make(chan string, 1000)

type countingLogger struct{ slog.Handler }

func (l countingLogger) Handle(ctx context.Context, r slog.Record) error {
	if strings.Contains(r.Message, "for the source") {
		slowLines <- r.Message
	}
	if r.Level >= slog.LevelError {
		errorLines.Add(1)
	}
	return l.Handler.Handle(ctx, r)
}

// Stopping while a file is loading is no error, a source that fails is one.
func TestStopIsNoErrorInTheLog(t *testing.T) {
	_ = pool.Global()
	for _, streams := range []int{0, 4} {
		for _, stop := range []string{"context", "close"} {
			for _, sourceErr := range []error{nil, errors.New("boom")} {
				t.Run(fmt.Sprintf("%d streams/%s/%v", streams, stop, sourceErr), func(t *testing.T) {
					errorLines.Swap(0)
					synctest.Test(t, func(t *testing.T) {
						_, dls := newScripted(t, 64*mib, streams, func(ctx context.Context, _ int64, _ io.Reader) (io.ReadCloser, error) {
							if sourceErr != nil {
								return nil, sourceErr
							}
							return io.NopCloser(silence(ctx)), nil
						})
						read := download(dls, ranges.Range{Pos: 0, Size: mib})
						time.Sleep(time.Second)
						if stop == "context" {
							dls.cancel() // as that of the cache does
						}
						require.NoError(t, dls.Close(nil))
						require.Error(t, <-read)
					})
					assert.Equal(t, sourceErr != nil, errorLines.Load() > 0)
				})
			}
		}
	}
}

// A read that waited for long and then worked is named in the log, but a line
// that stays slow does not fill it.
func TestSlowReadIsLogged(t *testing.T) {
	_ = pool.Global()
	for name, test := range map[string]struct {
		wait   time.Duration // before the source answers
		refuse bool          // it gives an error meanwhile
		reads  int64         // of 1 MiB, each from a place of its own
		lines  []string
	}{
		"quick":        {wait: 8 * time.Second, reads: 3},
		"slow once":    {wait: 25 * time.Second, reads: 1, lines: []string{"a read at 0 waited 25s for the source"}},
		"with a cause": {wait: 25 * time.Second, refuse: true, reads: 1, lines: []string{"for the source, last error: boom"}},
		"never":        {wait: time.Hour, reads: 1},
		"stays slow": {wait: 25 * time.Second, reads: 5, lines: []string{
			"a read at 0 waited 25s for the source",
			"a read at 96Mi waited 25s for the source",
		}},
	} {
		for _, streams := range []int{0, 4} {
			t.Run(fmt.Sprintf("%s/%d streams", name, streams), func(t *testing.T) {
				for len(slowLines) > 0 {
					<-slowLines
				}
				synctest.Test(t, func(t *testing.T) {
					begin := time.Now()
					_, dls := newScripted(t, 256*mib, streams, func(ctx context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
						if test.refuse {
							if time.Since(begin) < test.wait {
								time.Sleep(3 * time.Second)
								return nil, errors.New("boom")
							}
							return io.NopCloser(in), nil
						}
						select {
						case <-time.After(test.wait):
							return io.NopCloser(in), nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					})
					for i := range test.reads {
						err := waitFor(t, download(dls, ranges.Range{Pos: i * 32 * mib, Size: mib}), time.Hour, "read")
						assert.Equal(t, test.wait > stallLimit, err != nil)
					}
					require.NoError(t, dls.Close(nil))
				})
				require.Len(t, slowLines, len(test.lines))
				for _, line := range test.lines {
					assert.Contains(t, <-slowLines, line)
				}
			})
		}
	}
}
