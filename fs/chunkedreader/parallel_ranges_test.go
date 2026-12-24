package chunkedreader

import (
	"context"
	"io"
	"slices"
	"sync"
	"testing"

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
		{"half a chunk left", 3*chunk + chunk/2, [][2]int64{{3*chunk + chunk/2, 4 * chunk}, {4 * chunk, 5 * chunk}, {5 * chunk, size}}},
		{"late in a chunk", 3*chunk + chunk/2 + 1, [][2]int64{{3*chunk + chunk/2 + 1, 5 * chunk}, {5 * chunk, size}}},
		{"late in the last whole chunk", 5*chunk - 1, [][2]int64{{5*chunk - 1, size}}},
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
