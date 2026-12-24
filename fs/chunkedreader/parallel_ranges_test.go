package chunkedreader

import (
	"context"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/multipart"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingObject notes the ranges asked for.
type recordingObject struct {
	fs.Object
	mu     sync.Mutex
	ranges [][2]int64 // start and end
}

func (o *recordingObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	for _, option := range options {
		if r, ok := option.(*fs.RangeOption); ok {
			o.mu.Lock()
			o.ranges = append(o.ranges, [2]int64{r.Start, r.End + 1})
			o.mu.Unlock()
		}
	}
	return o.Object.Open(ctx, options...)
}

// opened returns the ranges in the order of the file.
func (o *recordingObject) opened() [][2]int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.SortedFunc(slices.Values(o.ranges), func(a, b [2]int64) int { return int(a[0] - b[0]) })
}

// Only the first range may start in the middle of a chunk: the server reads
// whole blocks, so each range on no boundary costs it a block more.
func TestParallelRangesStartOnChunks(t *testing.T) {
	const kib, chunk = 1024, 4 * multipart.BufferSize
	const size = 5*chunk + 100*kib
	content := makeContent(t, size)
	for _, test := range []struct {
		name   string
		offset int64
		want   [][2]int64
	}{
		{"start", 0, [][2]int64{{0, chunk}, {chunk, 2 * chunk}, {2 * chunk, 3 * chunk}, {3 * chunk, 4 * chunk}, {4 * chunk, 5 * chunk}, {5 * chunk, size}}},
		{"on a chunk", 3 * chunk, [][2]int64{{3 * chunk, 4 * chunk}, {4 * chunk, 5 * chunk}, {5 * chunk, size}}},
		{"early in a chunk", 3*chunk + kib, [][2]int64{{3*chunk + kib, 4 * chunk}, {4 * chunk, 5 * chunk}, {5 * chunk, size}}},
		{"late in a chunk", 4*chunk - 1, [][2]int64{{4*chunk - 1, 4 * chunk}, {4 * chunk, 5 * chunk}, {5 * chunk, size}}},
		{"in the rest", size - 1, [][2]int64{{size - 1, size}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := &recordingObject{Object: mockobject.New("film").WithContent(content, mockobject.SeekModeNone)}
			cr := New(context.Background(), o, chunk, 0, 4)
			_, err := cr.Seek(test.offset, io.SeekStart)
			require.NoError(t, err)
			got, err := io.ReadAll(cr)
			require.NoError(t, err)
			assert.True(t, slices.Equal(content[test.offset:], got), "wrong bytes")
			assert.Equal(t, test.want, o.opened())
			require.NoError(t, cr.Close())
		})
	}
}

// Behind its limit a reader starts a stream only for a read, never ahead of it.
func TestParallelLimit(t *testing.T) {
	const chunk = multipart.BufferSize
	content := makeContent(t, 8*chunk)
	o := &recordingObject{Object: mockobject.New("film").WithContent(content, mockobject.SeekModeNone)}
	cr := newParallel(context.Background(), o, chunk, 4).(*parallel)
	defer func() { require.NoError(t, cr.Close()) }()
	got := make([]byte, 0, len(content))
	read := func(n int) {
		buf := make([]byte, n)
		_, err := io.ReadFull(cr, buf)
		require.NoError(t, err)
		got = append(got, buf...)
	}
	opened := func(want int) {
		t.Helper()
		assert.Eventually(t, func() bool { return len(o.opened()) == want }, 5*time.Second, time.Millisecond)
		time.Sleep(20 * time.Millisecond)
		assert.Len(t, o.opened(), want)
	}
	cr.Limit(chunk)
	read(10)
	opened(1)
	cr.Limit(chunk + 1)
	read(10)
	opened(2)
	read(3*chunk - 20)
	opened(3)
	cr.Limit(0)
	read(5 * chunk)
	opened(8)
	assert.True(t, slices.Equal(content, got), "wrong bytes")
}
