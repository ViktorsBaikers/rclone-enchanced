package dircache

import (
	"fmt"
	"math/rand"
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

// Dropping one directory's counter leaves marks on other directories valid.
func TestDropDirEpochKeepsOtherFences(t *testing.T) {
	dc := NewPinned("", "root", nil)
	global := dc.NamespaceEpoch()
	dc.Put("a", "A")
	dc.BumpDir("A")
	mark := dc.DirEpochMark()
	dc.BumpDir("C")
	dc.Put("a", "A2") // alias flush drops A's counter
	require.NotContains(t, dc.dirEpochs, "a")
	require.NoError(t, dc.CheckDir(global, "B", mark))
	require.ErrorIs(t, dc.CheckDir(global, "C", mark), ErrNamespaceChanged)
}

// Whatever sequence of bumps and drops follows a snapshot, a directory bumped
// after it is rejected.
func TestDirEpochNeverMissesBump(t *testing.T) {
	dirs := []string{"a", "b", "c", "never-bumped"}
	type snapshot struct {
		dir   string
		fence uint64
		bumps int
	}
	for seed := range int64(200) {
		rnd := rand.New(rand.NewSource(seed))
		dc := NewPinned("", "root", nil)
		global := dc.NamespaceEpoch()
		bumps := map[string]int{}
		var snapshots []snapshot
		for range 60 {
			dir := dirs[rnd.Intn(len(dirs)-1)]
			switch op := rnd.Intn(20); {
			case op < 8:
				dc.BumpDir(dir)
				bumps[dir]++
			case op < 19:
				dc.cacheMu.Lock()
				dc.dropDirEpochLocked(dir)
				dc.cacheMu.Unlock()
			default:
				dc.cacheMu.Lock()
				dc.dropDirEpochsLocked() // the overflow path
				dc.cacheMu.Unlock()
			}
			for _, s := range snapshots {
				if bumps[s.dir] != s.bumps {
					require.ErrorIs(t, dc.CheckDir(global, s.dir, s.fence), ErrNamespaceChanged, "seed %d dir %s", seed, s.dir)
				}
			}
			for _, dir := range dirs {
				snapshots = append(snapshots,
					snapshot{dir, dc.DirEpoch(dir), bumps[dir]},
					snapshot{dir, dc.DirEpochMark(), bumps[dir]})
			}
		}
	}
}
