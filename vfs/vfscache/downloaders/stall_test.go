package downloaders

import (
	"context"
	"errors"
	"io"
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
