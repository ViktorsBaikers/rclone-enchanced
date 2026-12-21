package vfscache

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Without guarded upload, 8 writes in one open session replace metadata only
// during the first write, as v1.76.1 does (1 of 8). That write saves twice
// (v1.76.1: once): the dirty mark before bytes change and the new upload
// generation after. Never once per write.
func TestItemWriteSaveCadenceUnguarded(t *testing.T) {
	_, c := newItemTestCache(t)
	item, _ := c.get("cadence")
	require.NoError(t, item.Open(nil))
	require.NoError(t, item.Close(nil))
	require.NoError(t, item.Open(nil))
	// Each save replaces the file. Holding the old one open keeps its
	// identity from being reused, so a different file marks a save.
	held, err := os.Open(c.toOSPathMeta("cadence"))
	require.NoError(t, err)
	saves := 0
	for i := range 8 {
		_, err := item.WriteAt([]byte("x"), int64(i))
		require.NoError(t, err)
		old, err := held.Stat()
		require.NoError(t, err)
		now, err := os.Stat(c.toOSPathMeta("cadence"))
		require.NoError(t, err)
		if !os.SameFile(old, now) {
			saves++
			require.NoError(t, held.Close())
			held, err = os.Open(c.toOSPathMeta("cadence"))
			require.NoError(t, err)
		}
	}
	require.NoError(t, held.Close())
	assert.Equal(t, 1, saves, "writes that replaced metadata")
}
