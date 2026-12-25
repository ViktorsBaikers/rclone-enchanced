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

// The gap reads as zeros: neither does a new file, which no remote has, fail
// there, nor does a downloader that still runs after a truncate fill it.
func TestItemGapOfWritePastTheEndReadsAsZeros(t *testing.T) {
	const gap = 64 << 10
	b := bytes.Repeat([]byte("x"), 1<<20)
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%v", remote), func(t *testing.T) {
			r, c := newItemTestCache(t)
			for i := range 40 {
				name := fmt.Sprintf("file%d.bin", i)
				item, _ := c.get(name)
				if remote {
					r.WriteObject(context.Background(), name, string(bytes.Repeat([]byte("r"), gap)), time.Now())
					o, err := c.fremote.NewObject(context.Background(), name)
					require.NoError(t, err)
					require.NoError(t, item.Open(o))
					require.NoError(t, item.Truncate(0))
				} else {
					require.NoError(t, item.Open(nil))
				}
				whileBusy(t, func() {
					_, err := item.WriteAt(b, gap)
					require.NoError(t, err)
				}, func() {
					_, err := item.GetSize()
					assert.NoError(t, err)
					if remote {
						_, _, err = item.WriteAtNoOverwrite(bytes.Repeat([]byte("r"), gap), 0)
						assert.NoError(t, err)
					}
				})
				got := make([]byte, gap)
				_, err := item.ReadAt(got, 0)
				require.NoError(t, err, "file %d", i)
				require.Equal(t, gap, bytes.Count(got, []byte{0}), "file %d", i)
				require.NoError(t, item.Close(nil))
			}
		})
	}
}
