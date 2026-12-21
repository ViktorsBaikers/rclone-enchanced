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
	mark := dc.DirEpochMark()
	dc.BumpDir("A")
	require.ErrorIs(t, dc.CheckDir(global, "A", mark), ErrNamespaceChanged)
	require.NoError(t, dc.CheckDir(global, "B", mark))
	bumped := dc.DirEpochMark()
	dc.Put("a", "A2") // alias flush drops A's counter
	assert.NotContains(t, dc.dirEpochs, "a")
	require.ErrorIs(t, dc.CheckDir(global, "A", mark), ErrNamespaceChanged)
	require.NoError(t, dc.CheckDir(global, "A", bumped))
	require.ErrorIs(t, dc.CheckDir(global+1, "B", dc.DirEpochMark()), ErrNamespaceChanged)
	mark = dc.DirEpochMark()
	require.NoError(t, dc.CheckDir(global, "C", mark))
	dc.BumpDir("C")
	require.ErrorIs(t, dc.CheckDir(global, "C", mark), ErrNamespaceChanged)
	mark = dc.DirEpochMark()
	dc.BumpDir("d")
	require.ErrorIs(t, dc.CheckDir(global, "D", mark), ErrNamespaceChanged, "listing ID case must not hide a bump")
	dc.Flush()
	assert.Empty(t, dc.dirEpochs)
	require.NoError(t, dc.CheckDir(global, "C", dc.DirEpochMark()))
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

// Whatever sequence of bumps, re-aliases, flushes, overflows and global bumps
// follows a mark, a directory bumped after it is rejected, and so is every
// directory after a global bump.
func TestDirEpochNeverMissesBump(t *testing.T) {
	dirs := []string{"a", "b", "c", "never-bumped"}
	type snapshot struct {
		dir          string
		global, mark uint64
		bumps        int
		barriers     int
	}
	for seed := range int64(200) {
		rnd := rand.New(rand.NewSource(seed))
		dc := NewPinned("", "root", nil)
		bumps, barriers := map[string]int{}, 0
		var snapshots []snapshot
		for range 60 {
			dir := dirs[rnd.Intn(len(dirs)-1)]
			switch op := rnd.Intn(40); {
			case op < 16:
				dc.BumpDir(dir)
				bumps[dir]++
			case op < 36:
				dc.Put([]string{"x", "y"}[rnd.Intn(2)], dir) // drops the counter of a displaced alias
			case op < 37:
				dc.Flush()
			case op < 38:
				dc.cacheMu.Lock()
				dc.dropDirEpochsLocked() // the overflow path
				dc.cacheMu.Unlock()
			case op < 39:
				dc.InvalidateNamespace(nil)
				barriers++
			default:
				dc.FlushDir("x")
				barriers++
			}
			for _, s := range snapshots {
				if bumps[s.dir] != s.bumps || barriers != s.barriers {
					require.ErrorIs(t, dc.CheckDir(s.global, s.dir, s.mark), ErrNamespaceChanged, "seed %d dir %s", seed, s.dir)
				}
			}
			for _, dir := range dirs {
				s := snapshot{dir, dc.NamespaceEpoch(), dc.DirEpochMark(), bumps[dir], barriers}
				require.NoError(t, dc.CheckDir(s.global, dir, s.mark), "seed %d dir %s", seed, dir)
				snapshots = append(snapshots, s)
			}
		}
	}
}
