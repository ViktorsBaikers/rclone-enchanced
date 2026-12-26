package vfs

import (
	"slices"
	"strings"
	"sync"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
)

// renames makes renames wait for each other if one of them changes a path which
// the other has read: a rename reads its paths, moves the file or the directory
// on the remote and then changes the nodes and the cache. If a directory above
// moved meanwhile, the remote would create the old one again.
//
// Renames in directories that have nothing to do with each other do not wait, as
// the remote can take minutes.
//
// A remove or a change of the time waits for them too, or it could be of another
// file, but not for others of these: it needs the path and does not change it.
//
// This comes before all other locks and before the pause of uploads. Whoever
// holds it does not ask for it again, and nobody waits for it with the lock of a
// directory, a file (muRW and mu) or an item, or with a pause. It can not hang by
// itself, as everybody waits only for those that came before.
//
// The end of an upload must not wait for it, as a rename waits for that.
type renames struct {
	mu     sync.Mutex
	active []*activeRename // in the order in which they came
}

type activeRename struct {
	paths []string // in normal form
	keeps bool     // only needs them
	done  chan struct{}
}

// beginRename waits until no other rename can change the paths that paths returns, or
// uses them. They stay true until the caller calls end. Mkdir is a rename to a path
// in this sense.
func (vfs *VFS) beginRename(paths func() []string) (end func()) {
	return vfs.keepPaths(paths, false)
}

// keepPath waits until no rename can change the path that name returns. It stays true
// until the caller calls end.
func (vfs *VFS) keepPath(name func() string) (end func()) {
	return vfs.keepPaths(func() []string { return []string{name()} }, true)
}

func (vfs *VFS) keepPaths(paths func() []string, keeps bool) (end func()) {
	ci, r := fs.GetConfig(vfs.ctx), &vfs.renames
	normal := func() []string {
		names := paths()
		for i, name := range names {
			names[i] = operations.ToNormal(name, !ci.NoUnicodeNormalization, ci.IgnoreCaseSync || vfs.Opt.CaseInsensitive)
		}
		return names
	}
	for {
		own := &activeRename{paths: normal(), keeps: keeps, done: make(chan struct{})}
		var before []*activeRename
		r.mu.Lock()
		for _, other := range r.active {
			if !(keeps && other.keeps) && own.meets(other) {
				before = append(before, other)
			}
		}
		r.active = append(r.active, own)
		r.mu.Unlock()
		end = func() {
			r.mu.Lock()
			r.active = slices.DeleteFunc(r.active, func(other *activeRename) bool { return other == own })
			r.mu.Unlock()
			close(own.done)
		}
		for _, other := range before {
			<-other.done
		}
		if slices.Equal(own.paths, normal()) {
			return end
		}
		end() // one of those has moved a directory above
	}
}

// meets reports whether a path of a is a path of b or above it, or the other way
// round.
func (a *activeRename) meets(b *activeRename) bool {
	for _, p := range a.paths {
		for _, q := range b.paths {
			if p == q || strings.HasPrefix(p, q+"/") || strings.HasPrefix(q, p+"/") {
				return true
			}
		}
	}
	return false
}
