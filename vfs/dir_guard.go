package vfs

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// dirNamespace tracks freshness without retaining directories or taking their locks.
// A Dir may take mu while holding Dir.mu, never the reverse.
type dirNamespace struct {
	mu      sync.Mutex
	epoch   uint64
	listed  map[string]uint64    // path -> inode of the published listing
	all     uint64               // epoch of the last change that covers every directory
	changed map[string]dirChange // path -> last changes, bounded

	removing map[string]ownRemoval // ID -> entries this VFS removes, until their event

	resets chan struct{} // holds one signal after a change that covers every directory
}

// ownRemoval is the entry at path which the VFS removes from the directory
// with the inode dir.
type ownRemoval struct {
	path string
	dir  uint64
}

// dirChange holds the epochs of the last change of one directory's entries and
// of the last change of the directory with everything below it.
type dirChange struct {
	entries, subtree uint64
}

// dirChangeLimit bounds dirNamespace.changed; overflow counts as a change of
// every directory.
const dirChangeLimit = 4096

// _record notes a change at the current epoch. Call with n.mu held.
func (n *dirNamespace) _record(dir string, subtree bool) {
	change, ok := n.changed[dir]
	if !ok && len(n.changed) >= dirChangeLimit {
		clear(n.changed)
		n.all = n.epoch
	}
	if n.changed == nil {
		n.changed = make(map[string]dirChange)
	}
	if subtree {
		change.subtree = n.epoch
	} else {
		change.entries = n.epoch
	}
	n.changed[dir] = change
}

// _crossed reports whether a change after epoch covers dir: its own entries,
// or a folder at or above it. Call with n.mu held.
func (n *dirNamespace) _crossed(dir string, epoch uint64) bool {
	if n.all > epoch || n.changed[dir].entries > epoch {
		return true
	}
	for ; ; dir = vfscommon.FindParent(dir) {
		if n.changed[dir].subtree > epoch {
			return true
		}
		if dir == "" {
			return false
		}
	}
}

func (n *dirNamespace) invalidate(scope fs.ChangeScope) error {
	if !scope.All && len(scope.Parents) == 0 && len(scope.Subtrees) == 0 {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.epoch++
	if scope.All {
		n.all = n.epoch
		clear(n.listed)
		clear(n.removing) // their events may be lost
		n._reset()
		return nil
	}
	own := n.removing[scope.RemovedID]
	delete(n.removing, scope.RemovedID)
	for _, parent := range scope.Parents {
		n._record(parent, false)
		// The listing which lost the entry already is still right.
		if own.path == "" || own.path != scope.RemovedPath || n.listed[parent] != own.dir {
			delete(n.listed, parent)
			// A removal without an event of its own must not match a later one.
			for id, r := range n.removing {
				if vfscommon.FindParent(r.path) == parent {
					delete(n.removing, id)
				}
			}
		}
	}
	for _, subtree := range scope.Subtrees {
		n._record(subtree, true)
		if subtree == "" {
			clear(n.listed)
			break
		}
		for remote := range n.listed {
			rest, matches := strings.CutPrefix(remote, subtree)
			if matches && (rest == "" || rest[0] == '/') {
				delete(n.listed, remote)
			}
		}
	}
	return nil
}

// _reset signals that the directories are to be refreshed.
func (n *dirNamespace) _reset() {
	select {
	case n.resets <- struct{}{}:
	default:
	}
}

// removes notes that the VFS is about to remove entry at path from d. Call done
// afterwards; gone reports whether d lost the entry.
func (n *dirNamespace) removes(d *Dir, path string, entry fs.DirEntry) (done func(gone bool)) {
	ider, ok := entry.(fs.IDer)
	if n == nil || d == nil || !ok || ider.ID() == "" {
		return func(bool) {}
	}
	id := ider.ID()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.removing == nil || len(n.removing) >= dirChangeLimit {
		n.removing = make(map[string]ownRemoval)
	}
	n.removing[id] = ownRemoval{path, d.inode}
	return func(gone bool) {
		if gone {
			return
		}
		n.mu.Lock()
		_, waiting := n.removing[id]
		delete(n.removing, id)
		n.mu.Unlock()
		if !waiting { // the event did not make d stale
			_ = n.invalidate(fs.ChangeScope{Parents: []string{vfscommon.FindParent(path)}})
		}
	}
}

// dirRead is a listing of the directory at path.
type dirRead struct {
	path    string
	epoch   uint64
	started time.Time
	done    chan struct{}
	err     error // set before done is closed
}

var errRootMissing = errors.New("root folder of the mount is missing on the server")

var errDirReadInvalidated = errors.New("directory changed during read")

const maxDirReadRetries = 3

// dirReadRetryBase is the delay before the first repeated read; it doubles.
const dirReadRetryBase = 100 * time.Millisecond

// dirReadRetryLimit ends the repetition: a remote that needed longer has
// repeated the read itself, and the kernel keeps the directory locked.
const dirReadRetryLimit = 3 * time.Second

// dirReadInvalidated reports whether a pure directory read crossed a namespace
// event and may be repeated against a fresh epoch.
func dirReadInvalidated(err error) bool {
	return errors.Is(err, errDirReadInvalidated) || errors.Is(err, dircache.ErrNamespaceChanged)
}

// retryDirRead reports whether a read that failed with err is to be repeated,
// after waiting for it. attempt counts from 1. Call without Dir.mu held.
func (vfs *VFS) retryDirRead(attempt int, start time.Time, err error) bool {
	if !dirReadInvalidated(err) || attempt >= maxDirReadRetries || time.Since(start) > dirReadRetryLimit {
		return false
	}
	delay := dirReadRetryBase << (attempt - 1)
	if vfs.dirReadWait != nil {
		vfs.dirReadWait(delay)
	} else {
		select {
		case <-vfs.ctx.Done():
		case <-time.After(delay):
		}
	}
	return true
}

// listOutage is how long the listing of a folder waits for a server that is
// away. It is checked after each try, which takes longer if many folders wait.
// Plex takes a folder with an error for an empty one and deletes its films from
// the library.
const listOutage = 2 * time.Minute

// lookupOutage is the same for the lookup of a name. The kernel repeats one that
// failed if it knew the name, so a program waits as long as for a listing.
const lookupOutage = listOutage / 2

// _readDirWait is _readDirRetry, which outlasts an outage of the server. The end
// of ctx counts only after the first failure: a mount ends ctx for every signal
// that the reader gets, and a reader may take that for the end of the folder.
// Call with d.mu held; it is released while it waits.
func (d *Dir) _readDirWait(ctx context.Context) error {
	start := time.Now()
	return d._outlast(ctx, d._readDirRetry(d.vfs.ctx), start, listOutage)
}

// _outlast repeats a read of the directory, which failed with err, until limit
// after start if the server is away. Call with d.mu held, as _readDirWait.
func (d *Dir) _outlast(ctx context.Context, err error, start time.Time, limit time.Duration) error {
	away := err != nil && serverIsAway(err)
	// After an outage the events of that time can cross several listings.
	for away && err != nil && (serverIsAway(err) || dirReadInvalidated(err)) && time.Since(start) < limit {
		fs.Debugf(d.path, "Server is or was away, waiting to list the folder: %v", err)
		d.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-d.vfs.ctx.Done():
		case <-time.After(time.Second):
		}
		d.mu.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.vfs.ctx.Err() != nil {
			return err
		}
		err = d._readDirRetry(ctx)
	}
	return err
}

// serverIsAway reports whether the server or a proxy before it gave no answer,
// rather than one about the folder.
func serverIsAway(err error) bool {
	var answer interface{ ServerIsAway() bool }
	if errors.As(err, &answer) {
		return answer.ServerIsAway()
	}
	return !dirReadInvalidated(err) && fserrors.ShouldRetry(err)
}

// refreshStartLimit is how long a refresh at the start waits for the first
// connection of the change events.
const refreshStartLimit = 5 * time.Second

// refreshPause is the shortest time between two refreshes that nobody asked for.
// It doubles with each one that failed, up to refreshPauseMax.
const (
	refreshPause    = time.Minute
	refreshPauseMax = 30 * time.Minute
)

// refresh reads the whole tree at the start, and again each time that every
// directory became stale at once, as when the change events had to start anew. One
// that failed is made again after a longer pause, or the same if the server is away.
func (vfs *VFS) refresh(pause time.Duration) {
	defer vfscommon.RecoverPanic(vfs.f, nil)
	fs.Debugf(vfs.f, "Refreshing VFS directory cache")
	n := vfs.namespace
	if n != nil && vfs.Opt.PollInterval > 0 {
		// The first connection makes every earlier listing stale, as a change
		// between the two would be lost.
		select {
		case <-n.resets:
		case <-time.After(refreshStartLimit):
			fs.Debugf(vfs.f, "Refreshing the directory cache without change events")
		case <-vfs.ctx.Done():
		}
	}
	for wait := pause; vfs.ctx.Err() == nil; {
		err := vfs.root.refreshTree()
		if err != nil {
			fs.Errorf(vfs.f, "Error refreshing VFS directory cache: %v", err)
		}
		if n == nil {
			return
		}
		if err != nil && !serverIsAway(err) {
			wait = min(2*wait, refreshPauseMax) // during a long import it may fail for hours
		} else {
			wait = pause
		}
		select {
		case <-vfs.ctx.Done():
		case <-time.After(wait):
		}
		select {
		case <-vfs.ctx.Done():
		case <-n.resets:
		}
	}
}

// A reader of a folder that a running refresh covers waits for it, or each of
// thousands of folders is asked for twice. The first ones do not, so that a film
// opens at once; a walk of the whole tree then waits longer with each folder.
const (
	refreshWaitFree  = 8                      // folders without a wait
	refreshWaitStep  = 10 * time.Millisecond  // longer for each folder
	refreshWaitMax   = 100 * time.Millisecond // for one folder, as a film may open beside the walk
	refreshWaitLimit = 30 * time.Second       // after the start of the refresh nobody waits
)

// treeRefresh is a running refresh of the tree at path.
type treeRefresh struct {
	path    string
	started time.Time
	readers atomic.Int64 // folders somebody asked for
	done    chan struct{}
}

// _waitForRefresh waits a short time for a refresh that covers d. It reports
// whether it did. Call with d.mu held; it is released meanwhile.
func (d *Dir) _waitForRefresh() bool {
	r := d.vfs.refreshing.Load()
	if r == nil || r.path != "" && d.path != r.path && !strings.HasPrefix(d.path, r.path+"/") || time.Since(r.started) > refreshWaitLimit {
		return false
	}
	n := r.readers.Add(1) - refreshWaitFree
	if n <= 0 {
		return false
	}
	timer := time.NewTimer(min(time.Duration(n)*refreshWaitStep, refreshWaitMax))
	defer timer.Stop()
	d.mu.Unlock()
	defer d.mu.Lock()
	select {
	case <-r.done:
	case <-timer.C:
	case <-d.vfs.ctx.Done():
	}
	return true
}

// refreshTree is refresh for the directory with everything below it.
func (d *Dir) refreshTree() error {
	if d.vfs.namespace != nil {
		r := &treeRefresh{path: d.Path(), started: time.Now(), done: make(chan struct{})}
		if d.vfs.refreshing.CompareAndSwap(nil, r) {
			defer close(r.done)
			defer d.vfs.refreshing.Store(nil)
		}
	}
	return d.refresh(func() error {
		n := d.vfs.namespace
		if n == nil || d.parent != nil {
			return d.readDirTree()
		}
		select {
		case <-n.resets: // this listing begins after it
		default:
		}
		err := d.readDirTree()
		if err != nil {
			n._reset()
		}
		return err
	})
}

// refreshTries is how often a refresh is made. One more costs some pages, and
// without it a walk asks for each folder.
const refreshTries = 6

// refresh runs read, which is readDir or readDirTree of d, again if a change
// crossed it. Nobody holds a lock meanwhile, so it may take its time.
func (d *Dir) refresh(read func() error) error {
	for attempt := 1; ; attempt++ {
		err := read()
		if attempt == refreshTries || !d.vfs.retryDirRead(min(attempt, maxDirReadRetries-1), time.Now(), err) {
			return err
		}
	}
}

// _readDirRetry reads the directory, repeating a read crossed by a namespace
// event at most maxDirReadRetries times in all. Call with d.mu held; it is
// released during a delay, never after a successful read.
func (d *Dir) _readDirRetry(ctx context.Context) error {
	start := time.Now()
	for attempt := 1; ; attempt++ {
		err := d._readDir(ctx)
		if err == nil {
			return nil
		}
		d.mu.Unlock()
		again := d.vfs.retryDirRead(attempt, start, err)
		d.mu.Lock()
		if !again {
			return err
		}
	}
}

// _sawRoot notes that the root was listed: from then on a missing root is an
// error, not an empty folder, until the VFS removes it. Without real folders a
// root goes missing with its last file. Call with d.mu held.
func (d *Dir) _sawRoot() {
	d.missing = false
	d.seen = d.parent == nil && d.f.Features().CanHaveEmptyDirectories
}

// _forgetListing removes this Dir's publication, without affecting a newer inode at the same path.
func (d *Dir) _forgetListing() {
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		if n.listed[d.path] == d.inode {
			delete(n.listed, d.path)
		}
		n.mu.Unlock()
	}
}

// _readState captures freshness and the origin epoch together, with Dir.mu held.
func (d *Dir) _readState(when time.Time) (age time.Duration, stale bool, epoch uint64) {
	age, stale = d._age(when)
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		epoch = n.epoch
		stale = stale || n.listed[d.path] != d.inode
		n.mu.Unlock()
	}
	return
}

// _expire makes the next reader ask the remote again, also if a listing is under
// way, which may be older than what the caller knows. Call with d.mu held.
func (d *Dir) _expire() {
	d.read, d.expired = time.Time{}, time.Now()
}

// _joinable reports whether a new reader may use the unfinished listing r. Call
// with d.mu held.
func (d *Dir) _joinable(r *dirRead) bool {
	return r.path == d.path && !d.expired.After(r.started) && (d.vfs.namespace == nil || d.vfs.namespace._joinable(r, d.path))
}

// _joinable reports whether an unfinished read of dir is not crossed by any
// change so far. Call with Dir.mu held.
func (n *dirNamespace) _joinable(r *dirRead, dir string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return r.path == dir && !n._crossed(dir, r.epoch)
}

// _beginReadPublication keeps a partially merged listing stale if an event wins the race.
// when is the time at which the read started. A read overtaken by a later one is
// not to be merged.
func (d *Dir) _beginReadPublication(when time.Time, epoch uint64) (overtaken bool, err error) {
	if d.forgot.After(when) {
		return false, errDirReadInvalidated
	}
	overtaken = d.merged != nil && when.Before(d.merged.started)
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		if n._crossed(d.path, epoch) {
			n.mu.Unlock()
			return false, errDirReadInvalidated
		}
		if n.listed[d.path] == d.inode && !overtaken {
			delete(n.listed, d.path)
		}
		n.mu.Unlock()
	}
	if !overtaken {
		d.read = time.Time{}
	}
	return overtaken, nil
}

// _publishRead commits freshness as of when only if no change since the start of
// read covers this directory. If somebody asked to read again meanwhile, the
// readers of read get its entries and the next one asks again.
func (d *Dir) _publishRead(read *dirRead, when time.Time) error {
	d.merged = read
	d.cleanupTimer.Reset(d.vfs.dirCleanupAfter())
	if d.expired.After(read.started) {
		return nil
	}
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		if n._crossed(d.path, read.epoch) {
			n.mu.Unlock()
			return errDirReadInvalidated
		}
		n.listed[d.path] = d.inode
		d.read = when
		n.mu.Unlock()
	} else {
		d.read = when
	}
	return nil
}

// _addLocalNode installs a local-only entry which shadows anything the remote
// reports under the same leaf. Call with d.mu held.
func (d *Dir) _addLocalNode(leaf string, node Node) {
	if d.local == nil {
		d.local = make(map[string]struct{})
	}
	if d.virtual == nil {
		d.virtual = make(map[string]vState)
	}
	d.items[leaf] = node
	d.local[leaf] = struct{}{}
	if _, found := d.virtual[leaf]; !found {
		d.addVirtual(1)
	}
	if node.IsDir() {
		d.virtual[leaf] = vAddDir
	} else {
		d.virtual[leaf] = vAddFile
	}
}

// _ownChange notes that the VFS changed the entry leaf on the remote. A listing
// which started before may not show it. Call with d.mu held.
func (d *Dir) _ownChange(leaf string) {
	if d.own == nil {
		d.own = make(map[string]time.Time)
	}
	d.own[leaf] = time.Now()
}

// _newTime notes that the VFS sets the time of leaf on the remote. If leaf was
// forgotten, a listing under way starts again, as it would leave the name out.
// Call with d.mu held.
func (d *Dir) _newTime(leaf string) {
	if _, ok := d.items[leaf]; ok {
		d._ownChange(leaf)
	} else {
		d.forgot = time.Now()
	}
}

// _localStatLocked resolves a locally held pending node when the origin cannot
// be listed. Call with d.mu held.
func (d *Dir) _localStatLocked(leaf string) (Node, bool) {
	node, ok := d.items[leaf]
	if !ok {
		return nil, false
	}
	if _, localOnly := d.local[leaf]; localOnly {
		return node, true
	}
	cache := d.vfs.cache
	if cache == nil {
		return nil, false
	}
	cachePath := path.Join(d.path, leaf)
	switch n := node.(type) {
	case *File:
		if cache.HeldItem(n.CachePath()) != "" || cache.DirtyItem(n.CachePath()) != nil {
			return node, true
		}
	case *Dir:
		if cache.HeldInTree(cachePath) {
			return node, true
		}
	}
	return nil, false
}
