package downloaders

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/mockobject"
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
		waitFor(t, ended, time.Minute, "readers")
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
