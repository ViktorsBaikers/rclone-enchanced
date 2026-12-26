package chunkedreader

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/multipart"
	"github.com/rclone/rclone/lib/pool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// partialObject sends the first bytes of each range at once. For the rest it
// waits for rest and then fails with err, if that is set.
type partialObject struct {
	fs.Object
	content []byte
	first   int64
	rest    chan struct{}
	err     error
}

func (o *partialObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	start, count := int64(0), o.Size()
	for _, option := range options {
		if r, ok := option.(*fs.RangeOption); ok {
			start, count = r.Decode(o.Size())
		}
	}
	split := min(start+o.first, start+count)
	return io.NopCloser(io.MultiReader(
		bytes.NewReader(o.content[start:split]),
		waitReader{ctx: ctx, o: o},
		bytes.NewReader(o.content[split:start+count]),
	)), nil
}

type waitReader struct {
	ctx context.Context
	o   *partialObject
}

func (r waitReader) Read([]byte) (int, error) {
	select {
	case <-r.o.rest:
		if r.o.err != nil {
			return 0, r.o.err
		}
		return 0, io.EOF
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	}
}

// What has arrived is handed out at once, in pieces of 64 KiB, not when a page of
// 1 MiB is full. The end of a range needs no further word from the source.
func TestParallelHandsOutWhatArrived(t *testing.T) {
	const chunk, first = 4 * multipart.BufferSize, 128 * 1024
	content := makeContent(t, 3*chunk+100*1000)
	_ = pool.Global() // the shared pool must not belong to the test bubble
	for _, test := range []struct {
		name string
		at   int64
		err  error
		then func(t *testing.T, cr ChunkedReader, o *partialObject)
	}{
		{"the rest comes later", 1000, nil, func(t *testing.T, cr ChunkedReader, _ *partialObject) {
			got, err := io.ReadAll(cr)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(content[1000+first:], got), "wrong bytes")
		}},
		{"seek in a page that is not full", chunk, nil, func(t *testing.T, cr ChunkedReader, _ *partialObject) {
			got := make([]byte, 1000)
			for _, at := range []int64{chunk + 50000, chunk + first - 1000, chunk + 1} {
				_, err := cr.Seek(at, io.SeekStart)
				require.NoError(t, err)
				_, err = io.ReadFull(cr, got)
				require.NoError(t, err)
				assert.True(t, bytes.Equal(content[at:at+1000], got), "wrong bytes at %d", at)
			}
		}},
		{"the connection dies", 0, fserrors.NoLowLevelRetryError(errors.New("connection reset")), func(t *testing.T, cr ChunkedReader, o *partialObject) {
			_, err := cr.Read(make([]byte, 1))
			assert.ErrorIs(t, err, o.err)
		}},
		{"a seek to bytes that never arrive", 0, fserrors.NoLowLevelRetryError(errors.New("connection reset")), func(t *testing.T, cr ChunkedReader, o *partialObject) {
			const at = first + 100000
			_, err := cr.Seek(at, io.SeekStart)
			require.ErrorIs(t, err, o.err)
			_, err = cr.Seek(at, io.SeekStart)
			require.NoError(t, err)
			got := make([]byte, 1000)
			_, err = io.ReadFull(cr, got)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(content[at:at+1000], got), "bytes of another place")
		}},
		{"the last range is short", 3 * chunk, nil, func(t *testing.T, cr ChunkedReader, _ *partialObject) {
			_, err := cr.Read(make([]byte, 1))
			assert.Equal(t, io.EOF, err)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := pool.Global().InUse()
			synctest.Test(t, func(t *testing.T) {
				o := &partialObject{Object: mockobject.New("film").WithContent(content, mockobject.SeekModeNone), content: content, first: first, rest: make(chan struct{}), err: test.err}
				time.AfterFunc(time.Minute, func() { close(o.rest) })
				cr := New(t.Context(), o, chunk, 0, 4)
				_, err := cr.Seek(test.at, io.SeekStart)
				require.NoError(t, err)
				start := time.Now()
				got := make([]byte, min(first, int64(len(content))-test.at))
				_, err = io.ReadFull(cr, got)
				require.NoError(t, err)
				assert.Zero(t, time.Since(start), "it waited for more")
				assert.True(t, bytes.Equal(content[test.at:test.at+int64(len(got))], got), "wrong bytes")
				synctest.Wait()
				assert.LessOrEqual(t, pool.Global().InUse()-before, 4, "one page for each stream")
				test.then(t, cr, o)
				_ = cr.Close()
				time.Sleep(time.Minute) // for the timer
			})
			assert.Equal(t, before, pool.Global().InUse(), "pages are given back")
		})
	}
}

// A range which fills its pages takes none for its end.
func TestParallelTakesNoPageForTheEnd(t *testing.T) {
	const chunk = 4 * multipart.BufferSize
	content := makeContent(t, 4*chunk)
	before := pool.Global().InUse()
	cr := New(context.Background(), mockobject.New("film").WithContent(content, mockobject.SeekModeNone), chunk, 0, 4)
	_, err := cr.Open()
	require.NoError(t, err)
	for _, s := range cr.(*parallel).streams {
		<-s.done
		assert.EqualValues(t, chunk, s.rw.Size())
	}
	assert.Equal(t, 16, pool.Global().InUse()-before)
	require.NoError(t, cr.Close())
	assert.Equal(t, before, pool.Global().InUse())
}
