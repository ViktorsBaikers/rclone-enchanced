package vfscache

import (
	"bytes"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every open looks at the size of the file. It must not cut off what a write
// adds at that moment, as the write reports success.
func TestItemOpenWhileWritingLosesNothing(t *testing.T) {
	const block, blocks = 4096, 8192
	_, c := newItemTestCache(t)
	item, _ := c.get("file.bin")
	require.NoError(t, item.Open(nil))
	var done atomic.Bool
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for !done.Load() {
				if assert.NoError(t, item.Open(nil)) {
					assert.NoError(t, item.Close(nil))
				}
				runtime.Gosched()
			}
		})
	}
	want := make([]byte, 0, block*blocks)
	for i := range blocks {
		b := bytes.Repeat([]byte{byte(1 + rand.IntN(255))}, block)
		n, err := item.WriteAt(b, int64(i*block))
		require.NoError(t, err)
		require.Equal(t, block, n)
		want = append(want, b...)
	}
	done.Store(true)
	wg.Wait()
	got := make([]byte, len(want))
	n, err := item.ReadAt(got, 0)
	require.NoError(t, err)
	require.Equal(t, len(want), n)
	lost := 0
	for i := 0; i < len(want); i += block {
		if !bytes.Equal(want[i:i+block], got[i:i+block]) {
			lost++
		}
	}
	assert.Zero(t, lost, "lost blocks")
	require.NoError(t, item.Close(nil))
}
