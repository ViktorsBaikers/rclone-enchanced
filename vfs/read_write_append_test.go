package vfs

import (
	"bytes"
	"os"
	"sync"
	"testing"

	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two programs append to one file. A write goes to the end of the file as it is
// then, not as it was before the write of the other one.
func TestRWFileHandleAppendTogether(t *testing.T) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	_, vfs := newTestVFSOpt(t, &opt)
	const block, blocks = 64 << 10, 200
	require.NoError(t, vfs.WriteFile("log", nil, 0600))
	var wg sync.WaitGroup
	for w := range 2 {
		fh, err := vfs.OpenFile("log", os.O_WRONLY|os.O_APPEND, 0600)
		require.NoError(t, err)
		wg.Go(func() {
			b := bytes.Repeat([]byte{byte('a' + w)}, block)
			for i := range blocks {
				n, err := 0, error(nil)
				if i%2 == 0 {
					n, err = fh.Write(b)
				} else {
					n, err = fh.WriteAt(b, 0)
				}
				assert.NoError(t, err)
				assert.Equal(t, block, n)
			}
			assert.NoError(t, fh.Close())
		})
	}
	wg.Wait()
	got, err := vfs.ReadFile("log")
	require.NoError(t, err)
	assert.Len(t, got, 2*block*blocks)
	assert.Equal(t, block*blocks, bytes.Count(got, []byte("a")))
}
