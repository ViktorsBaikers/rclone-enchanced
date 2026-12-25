package dircache

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	dc.Put("a", "A2")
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

// Dropping the alias of a directory that changed after a mark leaves the mark
// valid for other directories.
func TestDropAliasKeepsOtherFences(t *testing.T) {
	dc := NewPinned("", "root", nil)
	global := dc.NamespaceEpoch()
	dc.Put("c", "C")
	mark := dc.DirEpochMark()
	dc.BumpDir("C")
	dc.Put("c", "C2")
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
				dc.Put([]string{"x", "y"}[rnd.Intn(2)], dir)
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

// A listing is rejected by a change of its directory, by the loss of its alias
// and by every barrier without limits, and only by those.
func TestListingFence(t *testing.T) {
	limited := func(scope fs.ChangeScope, ids ...string) func(*DirCache) {
		return func(dc *DirCache) {
			dc.InvalidateNamespace(func(v NamespaceView) fs.ChangeScope {
				v.LimitTo(ids...)
				return scope
			})
		}
	}
	for _, tc := range []struct {
		name    string
		change  func(*DirCache)
		current bool
	}{
		{"nothing", func(*DirCache) {}, true},
		{"folder elsewhere", limited(fs.ChangeScope{Parents: []string{"b"}, Subtrees: []string{"b/new"}}, "B"), true},
		{"flush elsewhere", func(dc *DirCache) { dc.FlushDir("b/sub") }, true},
		{"flush next to it", func(dc *DirCache) { dc.FlushDir("p/other") }, true},
		{"folder in it", limited(fs.ChangeScope{Parents: []string{"p/a"}, Subtrees: []string{"p/a/new"}}, "a"), false},
		{"parent moved", limited(fs.ChangeScope{Parents: []string{""}, Subtrees: []string{"p"}}, "root"), false},
		{"content", func(dc *DirCache) { dc.BumpDir("A") }, false},
		{"flush in it", func(dc *DirCache) { dc.FlushDir("p/a/sub") }, false},
		{"flush below an unknown folder", func(dc *DirCache) { dc.FlushDir("x/y") }, false},
		{"flush above it", func(dc *DirCache) { dc.FlushDir("p") }, false},
		{"replaced", func(dc *DirCache) { dc.Put("p/a", "A2") }, false},
		{"scope without limits", func(dc *DirCache) {
			dc.InvalidateNamespace(func(NamespaceView) fs.ChangeScope { return fs.ChangeScope{Parents: []string{"b"}} })
		}, false},
		{"everything, resolved again", func(dc *DirCache) {
			dc.InvalidateNamespace(nil)
			dc.Put("p", "P")
			dc.Put("p/a", "A")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dc := NewPinned("", "root", nil)
			for p, id := range map[string]string{"": "root", "p": "P", "p/a": "A", "b": "B", "b/sub": "S"} {
				dc.Put(p, id)
			}
			dc.BumpDir("A", "B")
			listing := dc.StartListing("p/a")
			listing.ID = "A"
			require.NoError(t, dc.CheckListing(listing))
			tc.change(dc)
			if tc.current {
				require.NoError(t, dc.CheckListing(listing))
				require.NoError(t, dc.PutListed("p/a/child", "CHILD", listing))
				return
			}
			require.ErrorIs(t, dc.CheckListing(listing), ErrNamespaceChanged)
			require.ErrorIs(t, dc.PutListed("p/a/child", "CHILD", listing), ErrNamespaceChanged)
			_, ok := dc.Get("p/a/child")
			require.False(t, ok)
		})
	}
	// Lookups and guarded receipts still see every barrier.
	dc := NewPinned("", "root", nil)
	epoch, mark := dc.NamespaceEpoch(), dc.DirEpochMark()
	limited(fs.ChangeScope{Parents: []string{"b"}}, "B")(dc)
	require.NotEqual(t, epoch, dc.NamespaceEpoch())
	require.NotEqual(t, mark, dc.DirEpochMark())
	epoch, mark = dc.NamespaceEpoch(), dc.DirEpochMark()
	dc.FlushDir("b")
	require.NotEqual(t, epoch, dc.NamespaceEpoch())
	require.NotEqual(t, mark, dc.DirEpochMark())
}

type fixedDirs map[string]string

func (d fixedDirs) FindLeaf(_ context.Context, pathID, leaf string) (string, bool, error) {
	id, ok := d[pathID+"/"+leaf]
	return id, ok, nil
}

func (d fixedDirs) CreateDir(context.Context, string, string) (string, error) {
	return "", errors.New("unexpected create")
}

func TestForgetPath(t *testing.T) {
	for _, tc := range []struct {
		forget        string
		dropped, kept []string
		rootID        string
	}{
		{"a/b", []string{"c", "c/d"}, nil, "B2"},
		{"a", []string{"c", "c/d"}, nil, "B2"},
		{"a/b/c", []string{"c", "c/d"}, []string{"cc"}, "B"},
		{"a/bb", nil, []string{"c", "c/d", "cc"}, "B"},
		{"c", nil, []string{"c", "c/d", "cc"}, "B"},
	} {
		t.Run(tc.forget, func(t *testing.T) {
			dirs := fixedDirs{"root/a": "A", "A/b": "B", "B/c": "C", "C/d": "D", "B/cc": "CC"}
			dc := NewPinned("a/b", "root", dirs)
			for _, dir := range []string{"c/d", "cc"} {
				_, err := dc.FindDir(t.Context(), dir, false)
				require.NoError(t, err)
			}
			epoch := dc.NamespaceEpoch()
			dc.ForgetPath(tc.forget)
			assert.Equal(t, len(tc.dropped) == 0, dc.CheckNamespace(epoch) == nil)
			for _, dir := range tc.dropped {
				_, ok := dc.Get(dir)
				assert.False(t, ok, dir)
			}
			for _, dir := range tc.kept {
				_, ok := dc.Get(dir)
				assert.True(t, ok, dir)
			}
			dirs["A/b"] = "B2"
			id, err := dc.FindDir(t.Context(), "", false)
			require.NoError(t, err)
			assert.Equal(t, tc.rootID, id)
		})
	}
	t.Run("root not found yet", func(t *testing.T) {
		dc := NewPinned("a/b", "root", fixedDirs{"root/a": "A"})
		_, err := dc.FindDir(t.Context(), "", false)
		require.ErrorIs(t, err, fs.ErrorDirNotFound)
		_, ok := dc.Get("a")
		require.True(t, ok)
		dc.ForgetPath("b")
		_, ok = dc.Get("a")
		assert.True(t, ok)
		dc.ForgetPath("a/b")
		_, ok = dc.Get("a")
		assert.False(t, ok)
	})
}

// slowDirs holds up the lookup of the folder slow.
type slowDirs struct {
	mu      sync.Mutex
	dirs    fixedDirs
	slow    string
	entered chan struct{}
	release chan struct{}
	lookups atomic.Int32
	created atomic.Int32
}

func (d *slowDirs) FindLeaf(ctx context.Context, pathID, leaf string) (string, bool, error) {
	d.lookups.Add(1)
	d.mu.Lock()
	id, found, err := d.dirs.FindLeaf(ctx, pathID, leaf)
	d.mu.Unlock()
	if leaf == d.slow {
		d.entered <- struct{}{}
		<-d.release
	}
	return id, found, err
}

func (d *slowDirs) CreateDir(_ context.Context, pathID, leaf string) (string, error) {
	d.created.Add(1)
	return pathID + "+" + leaf, nil
}

// One slow lookup holds up only those that need it. They share it, and a
// missing folder is created once.
func TestSlowLookupHoldsUpNobody(t *testing.T) {
	d := &slowDirs{dirs: fixedDirs{"root/a": "A", "root/b": "B", "B/c": "C"}, slow: "slow", entered: make(chan struct{}, 9), release: make(chan struct{})}
	dc := NewPinned("", "root", d)
	_, err := dc.FindDir(t.Context(), "a", false)
	require.NoError(t, err)
	results := make(chan string, 5)
	for i := range cap(results) {
		go func() {
			p := "a/slow"
			if i > 2 {
				p = fmt.Sprint("a/slow/", i)
			}
			id, err := dc.FindDir(t.Context(), p, true)
			assert.NoError(t, err)
			results <- id
		}()
	}
	<-d.entered
	free := make(chan error, 1)
	go func() {
		_, err := dc.FindDir(t.Context(), "a", false) // known
		if err == nil {
			_, err = dc.FindDir(t.Context(), "b/c", false) // looked up
		}
		if err == nil {
			_, err = dc.FindDir(t.Context(), "a/new", true)
		}
		if err == nil {
			_, err = dc.RootID(t.Context(), false)
		}
		free <- err
	}()
	select {
	case err := <-free:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(d.release)
		t.Fatal("every lookup waits for the slow one")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = dc.FindDir(ctx, "a/slow", false)
	require.ErrorIs(t, err, context.Canceled)
	close(d.release)
	var ids []string
	for range cap(results) {
		ids = append(ids, <-results)
	}
	slices.Sort(ids)
	require.Equal(t, []string{"A+slow", "A+slow", "A+slow", "A+slow+3", "A+slow+4"}, ids)
	require.EqualValues(t, 4, d.created.Load(), "new, slow and two in it")
	require.EqualValues(t, 7, d.lookups.Load(), "a, b, c, new, slow and two in it")
	require.Empty(t, dc.finding)
}

// The answer of a slow lookup does not undo a change made meanwhile.
func TestSlowLookupCrossedByChange(t *testing.T) {
	for name, change := range map[string]func(*DirCache){
		"everything": func(dc *DirCache) { dc.InvalidateNamespace(nil) },
		"flush":      func(dc *DirCache) { dc.FlushDir("a") },
		"root":       func(dc *DirCache) { dc.ForgetPath("r") },
	} {
		t.Run(name, func(t *testing.T) {
			d := &slowDirs{dirs: fixedDirs{"root/r": "R", "R/a": "A", "A/slow": "OLD"}, slow: "slow", entered: make(chan struct{}, 9), release: make(chan struct{})}
			dc := NewPinned("r", "root", d)
			result := make(chan error, 1)
			go func() {
				_, err := dc.FindDir(t.Context(), "a/slow", false)
				result <- err
			}()
			<-d.entered
			d.mu.Lock()
			d.dirs = fixedDirs{"root/r": "R", "R/a": "A2", "A2/slow": "NEW"}
			d.mu.Unlock()
			crossed := make(chan struct{})
			go func() { change(dc); close(crossed) }()
			select {
			case <-crossed:
			case <-time.After(5 * time.Second):
				t.Error("the change waits for the slow lookup")
			}
			close(d.release)
			require.ErrorIs(t, <-result, ErrNamespaceChanged)
			id, err := dc.FindDir(t.Context(), "a/slow", false)
			require.NoError(t, err)
			require.Equal(t, "NEW", id)
		})
	}
}
