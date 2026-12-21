package dircache

import (
	"fmt"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDirEpochMapBounded(t *testing.T) {
	dc := NewPinned("", "root", nil)
	global := dc.NamespaceEpoch()
	for i := range 10000 {
		dc.InvalidateNamespace(func(v NamespaceView) fs.ChangeScope {
			v.BumpDir(fmt.Sprintf("uncached-%d", i))
			return fs.ChangeScope{All: true}
		})
		require.LessOrEqual(t, len(dc.dirEpochs), dirEpochLimit)
	}
	assert.Equal(t, global, dc.NamespaceEpoch())
	dc.InvalidateNamespace(nil)
	assert.Empty(t, dc.dirEpochs)
	assert.NotEqual(t, global, dc.NamespaceEpoch())
}

// A dropped counter never returns to a value a listing already captured.
func TestDirEpochMonotonicAcrossDrops(t *testing.T) {
	dc := NewPinned("", "root", nil)
	global := dc.NamespaceEpoch()
	dc.Put("a", "A")
	a, b := dc.DirEpoch("A"), dc.DirEpoch("B")
	dc.BumpDir("A")
	require.ErrorIs(t, dc.CheckDir(global, "A", a), ErrNamespaceChanged)
	require.NoError(t, dc.CheckDir(global, "B", b))
	bumped := dc.DirEpoch("A")
	dc.Put("a", "A2") // alias flush drops A's counter
	assert.NotContains(t, dc.dirEpochs, "A")
	require.ErrorIs(t, dc.CheckDir(global, "A", a), ErrNamespaceChanged)
	require.NoError(t, dc.CheckDir(global, "A", bumped))
	require.ErrorIs(t, dc.CheckDir(global+1, "B", dc.DirEpoch("B")), ErrNamespaceChanged)
	mark := dc.DirEpochMark()
	require.NoError(t, dc.CheckDir(global, "C", mark))
	dc.BumpDir("C")
	require.ErrorIs(t, dc.CheckDir(global, "C", mark), ErrNamespaceChanged)
	upper := dc.DirEpoch("D")
	dc.BumpDir("d")
	require.ErrorIs(t, dc.CheckDir(global, "D", upper), ErrNamespaceChanged, "listing ID case must not hide a bump")
	dc.Flush()
	assert.Empty(t, dc.dirEpochs)
	require.NoError(t, dc.CheckDir(global, "C", dc.DirEpoch("C")))
}
