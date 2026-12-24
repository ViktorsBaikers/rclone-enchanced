package vfscache

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Everything looks at the size of an open file. If that is while a write past
// the end makes it longer, the gap before the write still counts as zeros that
// were written here.
func TestItemSizeWhileWritingPastTheEnd(t *testing.T) {
	r, c := newItemTestCache(t)
	b := bytes.Repeat([]byte("x"), 1<<20)
	for i := range 40 {
		name := fmt.Sprintf("file%d.bin", i)
		r.WriteObject(context.Background(), name, "contents", time.Now())
		o, err := c.fremote.NewObject(context.Background(), name)
		require.NoError(t, err)
		item, _ := c.get(name)
		require.NoError(t, item.Open(o))
		whileBusy(t, func() {
			n, err := item.WriteAt(b, 100)
			require.NoError(t, err)
			require.Equal(t, len(b), n)
		}, func() {
			size, err := item.GetSize()
			assert.NoError(t, err)
			assert.True(t, size == 8 || size == 100+int64(len(b)), "size %d", size)
		})
		item.mu.Lock()
		rs := item.info.Rs
		item.mu.Unlock()
		require.False(t, rs.FindMissing(ranges.Range{Pos: 8, Size: 92 + int64(len(b))}).Size > 0, "file %d: %v", i, rs)
		require.NoError(t, item.Close(nil))
	}
}
