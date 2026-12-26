package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/dirtree"
	"github.com/rclone/rclone/fs/list"
	"github.com/rclone/rclone/fs/log"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/lib/sanitize"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/rclone/rclone/vfs/vfscommon"
	"golang.org/x/text/unicode/norm"
)

// Dir represents a directory entry
type Dir struct {
	aux                      // values attached by users of the VFS
	vfs          *VFS        // read only
	inode        uint64      // read only: inode number
	f            fs.Fs       // read only
	cleanupTimer *time.Timer // read only: timer to call cacheCleanup

	mu      sync.RWMutex // protects the following
	parent  *Dir         // parent, nil for root
	path    string
	entry   fs.Directory
	read    time.Time            // time directory entry last read
	items   map[string]Node      // directory entries - can be empty but not nil
	virtual map[string]vState    // virtual directory entries - may be nil
	local   map[string]struct{}  // local-only entries which shadow the remote
	listing *dirRead             // the running listing, if any
	merged  *dirRead             // the listing which items show, nil if they were forgotten
	seen    bool                 // the root was listed and the VFS did not remove it since
	removed bool                 // by the VFS, so what has its path is another directory
	own     map[string]time.Time // when the VFS last changed an entry on the remote - may be nil
	missing bool                 // the missing root was logged
	forgot  time.Time            // a listing which started before is not used, as what tells its age was forgotten
	expired time.Time            // when somebody last asked to read again; an older listing is not fresh

	arriving map[string]bool               // names which a rename under way will give to an entry, and whether a listing had them - may be nil, protected by mu
	dropped  map[string]weak.Pointer[File] // files which are not in items but may be in use - may be nil, protected by mu

	modTimeMu     sync.Mutex // protects the following - leaf lock: take no other locks while holding it
	modTime       time.Time
	remoteModTime time.Time // modTime without the changes of the VFS

	moving int // renames of this directory on the remote under way, protected by vfs.virtualMu

	_virtuals atomic.Int32 // number of virtual directory entries in this directory and children
}

//go:generate stringer -type=vState

// vState describes the state of the virtual directory entries
type vState byte

const (
	vOK      vState = iota // Not virtual
	vAddFile               // added file
	vAddDir                // added directory
	vDel                   // removed file or directory
)

func newDir(vfs *VFS, f fs.Fs, parent *Dir, fsDir fs.Directory) *Dir {
	d := &Dir{
		vfs:     vfs,
		f:       f,
		parent:  parent,
		entry:   fsDir,
		path:    fsDir.Remote(),
		modTime: fsDir.ModTime(vfs.ctx),
		inode:   newInode(),
		items:   make(map[string]Node),
	}
	d.remoteModTime = d.modTime
	// Set timer up like this to avoid race of d.cacheCleanup being called
	// before d.cleanupTimer is assigned to
	d.cleanupTimer = time.AfterFunc(time.Hour, d.cacheCleanup)
	d.cleanupTimer.Reset(vfs.dirCleanupAfter())
	return d
}

// dirCleanupAfter returns when to clean up a directory. A directory which has
// virtual entries, and with it its parents, starts over each time, so without
// a minimum a small DirCacheTime keeps the CPU busy.
func (vfs *VFS) dirCleanupAfter() time.Duration {
	return max(time.Duration(vfs.Opt.DirCacheTime)*2, time.Second)
}

func (d *Dir) cacheCleanup() {
	defer func() {
		// We should never panic here
		_ = recover()
	}()

	when := time.Now()

	d.mu.Lock()
	_, stale := d._age(when)
	listing := d.listing != nil // which sets the timer again
	d.mu.Unlock()

	if stale && !listing {
		d.ForgetAll()
	}
}

// String converts it to printable
func (d *Dir) String() string {
	if d == nil {
		return "<nil *Dir>"
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.path + "/"
}

// Dumps the directory tree to the string builder with the given indent
//
//lint:ignore U1000 false positive when running staticcheck,
//nolint:unused // Don't include unused when running golangci-lint
func (d *Dir) dumpIndent(out *strings.Builder, indent string) {
	if d == nil {
		fmt.Fprintf(out, "%s<nil *Dir>\n", indent)
		return
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	fmt.Fprintf(out, "%sPath: %s\n", indent, d.path)
	fmt.Fprintf(out, "%sEntry: %v\n", indent, d.entry)
	fmt.Fprintf(out, "%sRead: %v\n", indent, d.read)
	fmt.Fprintf(out, "%s- items %d\n", indent, len(d.items))
	// Sort?
	for leaf, node := range d.items {
		switch x := node.(type) {
		case *Dir:
			fmt.Fprintf(out, "%s  %s/ - %v\n", indent, leaf, x)
			// check the parent is correct
			if x.parent != d {
				fmt.Fprintf(out, "%s  PARENT POINTER WRONG\n", indent)
			}
			x.dumpIndent(out, indent+"\t")
		case *File:
			fmt.Fprintf(out, "%s  %s - %v\n", indent, leaf, x)
		default:
			panic("bad dir entry")
		}
	}
	fmt.Fprintf(out, "%s- virtual %d\n", indent, len(d.virtual))
	for leaf, state := range d.virtual {
		fmt.Fprintf(out, "%s  %s - %v\n", indent, leaf, state)
	}
}

// Dumps a nicely formatted directory tree to a string
//
//lint:ignore U1000 false positive when running staticcheck,
//nolint:unused // Don't include unused when running golangci-lint
func (d *Dir) dump() string {
	var out strings.Builder
	d.dumpIndent(&out, "")
	return out.String()
}

// IsFile returns false for Dir - satisfies Node interface
func (d *Dir) IsFile() bool {
	return false
}

// IsDir returns true for Dir - satisfies Node interface
func (d *Dir) IsDir() bool {
	return true
}

// Mode bits of the directory - satisfies Node interface
func (d *Dir) Mode() (mode os.FileMode) {
	return os.FileMode(d.vfs.Opt.DirPerms)
}

// Name (base) of the directory - satisfies Node interface
func (d *Dir) Name() (name string) {
	d.mu.RLock()
	name = path.Base(d.path)
	d.mu.RUnlock()
	if name == "." {
		name = "/"
	}
	return name
}

// Path of the directory - satisfies Node interface
func (d *Dir) Path() (name string) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.path
}

// Inode returns the inode number - satisfies Node interface
func (d *Dir) Inode() uint64 {
	return d.inode
}

// Node returns the Node associated with this - satisfies Noder interface
func (d *Dir) Node() Node {
	return d
}

// hasVirtual returns whether the directory or children has virtual entries
func (d *Dir) hasVirtual() bool {
	return d._virtuals.Load() != 0
}

// addVirtual adds n virtual items to this directory and all of its parents
func (d *Dir) addVirtual(n int32) {
	d.vfs.virtualMu.Lock()
	defer d.vfs.virtualMu.Unlock()
	d._addVirtual(n)
}

// call with vfs.virtualMu held
func (d *Dir) _addVirtual(n int32) {
	for d != nil {
		d._virtuals.Add(n)
		d = d.parent
	}
}

// setMoving notes that a rename of d on the remote begins or ends.
func (d *Dir) setMoving(n int) {
	d.vfs.virtualMu.Lock()
	defer d.vfs.virtualMu.Unlock()
	d.moving += n
}

// isMoving reports whether d or a directory above it is being renamed.
func (d *Dir) isMoving() bool {
	d.vfs.virtualMu.Lock()
	defer d.vfs.virtualMu.Unlock()
	for ; d != nil; d = d.parent {
		if d.moving != 0 {
			return true
		}
	}
	return false
}

// ForgetAll forgets directory entries for this directory and any children.
//
// It does not invalidate or clear the cache of the parent directory.
//
// It returns true if the directory or any of its children had virtual
// entries. Such a directory keeps its entries until it is read again.
//
// The folders stay in any case: whoever holds one, as the kernel does, may be
// putting something into it. The next listing drops those that are gone. It also
// takes back the files which somebody still holds: with a second File for the
// same name a rename would reach only one of them.
func (d *Dir) ForgetAll() (hasVirtual bool) {
	// We run this part with RLock only to avoid deadlocks in the recursion

	d.mu.RLock()

	fs.Debugf(d.path, "forgetting directory cache")
	for _, node := range d.items {
		if dir, ok := node.(*Dir); ok {
			dir.ForgetAll()
		}
	}

	d.mu.RUnlock()

	// We run this part with Lock so we can modify the Dir

	d.mu.Lock()
	defer d.mu.Unlock()

	// Purge any unnecessary virtual entries
	d._purgeVirtual()

	d._forgetListing()
	d._expire()

	// Don't clear directory entries if there are virtual entries in this
	// directory or any children
	hasVirtual = d.hasVirtual()
	if !hasVirtual {
		if d.merged != nil && d.merged.started.After(d.forgot) {
			d.forgot = d.merged.started // an older listing is still overtaken
		}
		d.merged = nil
		maps.DeleteFunc(d.items, func(leaf string, node Node) bool {
			f, ok := node.(*File)
			if ok {
				d._drop(leaf, f)
			}
			return ok
		})
		if len(d.own) != 0 {
			d.own, d.forgot = nil, time.Now()
		}
		d.cleanupTimer.Stop()
	} else {
		d.cleanupTimer.Reset(d.vfs.dirCleanupAfter())
	}

	return hasVirtual
}

// _drop notes f, which is not in items but may be in use. Call with d.mu
// held.
func (d *Dir) _drop(leaf string, f *File) {
	if d.dropped == nil {
		d.dropped = make(map[string]weak.Pointer[File])
	}
	d.dropped[leaf] = weak.Make(f)
}

// forgetDirPath clears the cache for itself and all subdirectories if
// they match the given path. The path is specified relative from the
// directory it is called from.
//
// It does not invalidate or clear the cache of the parent directory.
func (d *Dir) forgetDirPath(relativePath string) {
	dir := d.cachedDir(relativePath)
	if dir == nil {
		return
	}
	dir.ForgetAll()
}

// invalidateDir invalidates the directory cache for absPath relative to the root
func (d *Dir) invalidateDir(absPath string) {
	node := d.vfs.root.cachedNode(absPath)
	if dir, ok := node.(*Dir); ok {
		dir.mu.Lock()
		if !dir.read.IsZero() {
			fs.Debugf(dir.path, "invalidating directory cache")
		}
		dir._expire()
		dir.mu.Unlock()
	}
}

// changeNotify invalidates the directory cache for the relativePath
// passed in.
//
// if entryType is a directory it invalidates the parent of the directory too.
func (d *Dir) changeNotify(relativePath string, entryType fs.EntryType) {
	defer log.Trace(d.path, "relativePath=%q, type=%v", relativePath, entryType)("")
	d.mu.RLock()
	absPath := path.Join(d.path, relativePath)
	d.mu.RUnlock()
	d.invalidateDir(vfscommon.FindParent(absPath))
	if entryType == fs.EntryDirectory {
		d.invalidateDir(absPath)
	}
}

// ForgetPath clears the cache for itself and all subdirectories if
// they match the given path. The path is specified relative from the
// directory it is called from. The cache of the parent directory is
// marked as stale, but not cleared otherwise.
// It is not possible to traverse the directory tree upwards, i.e.
// you cannot clear the cache for the Dir's ancestors or siblings.
func (d *Dir) ForgetPath(relativePath string, entryType fs.EntryType) {
	defer log.Trace(d.path, "relativePath=%q, type=%v", relativePath, entryType)("")
	d.mu.RLock()
	absPath := path.Join(d.path, relativePath)
	d.mu.RUnlock()
	if absPath != "" {
		d.invalidateDir(vfscommon.FindParent(absPath))
	}
	if entryType == fs.EntryDirectory {
		d.forgetDirPath(relativePath)
	}
}

// walk runs a function on all cached directories. It will be called
// on a directory's children first.
//
// The mutex will be held for the directory when fun is called
func (d *Dir) walk(fun func(*Dir)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, node := range d.items {
		if dir, ok := node.(*Dir); ok {
			dir.walk(fun)
		}
	}

	fun(d)
}

// countActiveWriters returns the number of writers active in this
// directory and any subdirectories.
func (d *Dir) countActiveWriters() (writers int) {
	d.walk(func(d *Dir) {
		// NB d.mu is held by walk() here
		fs.Debugf(d.path, "Looking for writers")
		for leaf, item := range d.items {
			fs.Debugf(leaf, "reading active writers")
			if file, ok := item.(*File); ok {
				n := file.activeWriters()
				if n != 0 {
					fs.Debugf(file, "active writers %d", n)
				}
				writers += n
			}
		}
	})
	return writers
}

// age returns the duration since the last time the directory contents
// was read and the content is considered stale. age will be 0 and
// stale true if the last read time is empty.
// age must be called with d.mu held.
func (d *Dir) _age(when time.Time) (age time.Duration, stale bool) {
	if d.read.IsZero() {
		return age, true
	}
	age = when.Sub(d.read)
	stale = age > time.Duration(d.vfs.Opt.DirCacheTime)
	return
}

// renameTree renames the directories under this directory
//
// path should be the desired path. The files keep theirs, see File.renameDir.
//
// Call with the lock of parent held. Another rename can have taken the directory
// out of it.
func (d *Dir) renameTree(dirPath string, parent *Dir) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.parent != parent {
		return
	}

	// Make sure the path is correct for each node
	if d.path != dirPath {
		fs.Debugf(d.path, "Renaming to %q", dirPath)
		d._forgetListing()
		delete(d.parent.items, name(d.path))
		d.path = dirPath
		d.parent.items[name(d.path)] = d
		d.entry = fs.NewDirCopy(d.vfs.ctx, d.entry).SetRemote(dirPath)
		d._expire() // the objects of its files have the old name
	}

	d._renameDirs()
}

// _renameDirs gives the directories in d, and those below, their paths after the
// one of d changed. Call with d.mu held.
func (d *Dir) _renameDirs() {
	for leaf, node := range d.items {
		switch x := node.(type) {
		case *Dir:
			x.renameTree(path.Join(d.path, leaf), d)
		case *File:
		default:
			panic("bad dir entry")
		}
	}
}

// rename should be called after the directory is renamed
//
// Reset the directory to new state, discarding all the objects and
// reading everything again
//
// The caller must move the entry between the old and the new parent's
// directory entries itself, holding each parent's lock as it does so. pause may
// hold the uploads of the files and ends for them. It returns an error if files
// with changes had to stay in the old directory, which is then there again.
func (d *Dir) rename(newParent *Dir, fsDir fs.Directory, pause *vfscache.Pause) error {
	if pause != nil {
		defer pause.Arrive(fsDir.Remote())()
	}
	modTime := fsDir.ModTime(d.vfs.ctx)
	d.modTimeMu.Lock()
	d.modTime, d.remoteModTime = modTime, modTime
	d.modTimeMu.Unlock()
	d.mu.Lock()
	oldPath, oldParent := d.path, d.parent
	d._forgetListing()
	d.vfs.virtualMu.Lock()
	virtuals := d._virtuals.Load() // a parent that does not count them would forget their files
	d.parent._addVirtual(-virtuals)
	newParent._addVirtual(virtuals)
	d.parent = newParent
	d.vfs.virtualMu.Unlock()
	d.entry = fsDir
	d.path = fsDir.Remote()
	newPath := d.path
	d._expire()
	// Rename the tree and keep its nodes: a mount goes on using the ones it
	// knows, and files may be open.
	d._renameDirs()
	d.mu.Unlock()

	var files []*File
	d.walk(func(d *Dir) {
		for _, node := range d.items {
			if f, ok := node.(*File); ok {
				files = append(files, f)
			}
		}
		for _, dropped := range d.dropped {
			if f := dropped.Value(); f != nil {
				files = append(files, f)
			}
		}
	})
	for _, f := range files {
		f.renameDir(pause)
	}

	// Rename the rest in the cache
	if d.vfs.cache == nil || !d.vfs.cache.DirExists(oldPath) {
		return nil
	}
	err := d.vfs.cache.DirRename(oldPath, newPath, pause)
	if err == nil {
		return nil
	}
	fs.Errorf(d, "Dir.Rename failed in Cache: %v", err)
	left := d.vfs.cache.LeftBehind(oldPath)
	if len(left) == 0 {
		return nil
	}
	nodes := make(map[string]*File, len(files))
	for _, f := range files {
		nodes[f.CachePath()] = f
	}
	for _, name := range left {
		oldParent.putBack(d, name, nodes[newPath+name[len(oldPath):]])
	}
	return fmt.Errorf("the folder on the remote was renamed to %q, but %d files with changes are still in %q, so keep both versions of them as they are until the upload: %w", newPath, len(left), oldPath, err)
}

// putBack shows a file with changes under name, which it has in the cache, after
// the directory moved took its name away. f is its node, if it has one, and takes
// its handles along. The version on the remote is where moved is now.
func (d *Dir) putBack(moved *Dir, name string, f *File) {
	dir := d
	names := strings.Split(strings.TrimPrefix(name[len(d.Path()):], "/"), "/")
	leaf := names[len(names)-1]
	for _, leaf := range names[:len(names)-1] {
		dir.mu.Lock()
		child, ok := dir.items[leaf].(*Dir)
		if !ok || child == moved {
			child = newDir(d.vfs, d.f, dir, fs.NewDir(path.Join(dir.path, leaf), time.Now()))
			dir._addNode(leaf, child, true)
			ok = false
		}
		dir.mu.Unlock()
		if !ok {
			if err := d.f.Mkdir(d.vfs.ctx, child.Path()); err != nil { // the upload tries again
				fs.Errorf(child, "Dir.Rename failed to make the old folder again: %v", err)
			}
		}
		dir = child
	}
	if f == nil {
		size, _ := d.vfs.cache.Item(name).GetSize()
		dir.AddVirtual(leaf, size, false)
		return
	}
	f.mu.RLock()
	now, leaf := f.d, f.leaf
	f.mu.RUnlock()
	if err := f.commitRename(dir, leaf, nil, func() error { f.o = nil; return nil }); err != nil {
		fs.Errorf(name, "Dir.Rename: %v", err)
		return
	}
	now.mu.Lock()
	now._deleteVirtual(leaf) // the version on the remote is there
	now._expire()
	now.mu.Unlock()
}

// convert path to name
func name(p string) string {
	p = path.Base(p)
	if p == "." {
		p = "/"
	}
	return p
}

// addObject adds a new object or directory to the directory
//
// The name passed in is marked as virtual as it hasn't been read from a remote
// directory listing.
//
// note that we add new objects rather than updating old ones
func (d *Dir) addObject(node Node) {
	d.addNode(node, false)
}

// addNode is addObject. changed says that the VFS has just changed the entry
// on the remote, so that an older listing does not undo it.
//
// A file which has left the directory meanwhile is not added.
func (d *Dir) addNode(node Node, changed bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	leaf := node.Name()
	if f, ok := node.(*File); ok {
		f.mu.RLock()
		leaf = f.leaf
		left := f.gone || f.d != d
		f.mu.RUnlock()
		if left {
			return
		}
	}
	d._addNode(leaf, node, changed)
}

// _addNode adds node as leaf. Call with d.mu held.
func (d *Dir) _addNode(leaf string, node Node, changed bool) {
	if changed {
		d._ownChange(leaf)
	}
	d.items[leaf] = node
	delete(d.dropped, leaf)
	if d.virtual == nil {
		d.virtual = make(map[string]vState)
	}
	vAdd := vAddFile
	if node.IsDir() {
		vAdd = vAddDir
	}
	if _, found := d.virtual[leaf]; !found {
		d.addVirtual(1)
	}
	d.virtual[leaf] = vAdd
	fs.Debugf(d.path, "Added virtual directory entry %v: %q", vAdd, leaf)
}

// AddVirtual adds a virtual object of name and size to the directory
//
// This will be replaced with a real object when it is read back from the
// remote.
//
// This is used by the vfs cache to insert objects that are uploading
// into the directory tree.
func (d *Dir) AddVirtual(leaf string, size int64, isDir bool) {
	var node Node
	d.mu.RLock()
	dPath := d.path
	_, found := d.items[leaf]
	d.mu.RUnlock()
	if found {
		// Don't overwrite existing objects
		return
	}
	if isDir {
		remote := path.Join(dPath, leaf)
		entry := fs.NewDir(remote, time.Now())
		node = newDir(d.vfs, d.f, d, entry)
	} else {
		isLink := false
		if d.vfs.Opt.Links {
			// since the path came from the cache it may have fs.LinkSuffix,
			// so remove it and mark the *File accordingly
			leaf, isLink = strings.CutSuffix(leaf, fs.LinkSuffix)
			if leaf == "" || leaf == "." || leaf == ".." {
				return
			}
		}
		f := newFile(d, dPath, nil, leaf)
		if isLink {
			f.setSymlink()
		}
		f.setSize(size)
		node = f
	}
	d.addObject(node)
}

// delObject removes an object from the directory
//
// The name passed in is marked as virtual as the delete it hasn't been read
// from a remote directory listing.
func (d *Dir) delObject(leaf string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d._delObject(leaf)
}

// delNode is delObject for node, unless leaf is another node by now.
func (d *Dir) delNode(leaf string, node Node) (gone bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d._delNode(leaf, node)
}

// _delNode is delNode. Call with d.mu held.
func (d *Dir) _delNode(leaf string, node Node) (gone bool) {
	if got, ok := d.items[leaf]; ok && got != node {
		if _, added := d.virtual[leaf]; !added {
			// After a forget it may be from a listing older than the change.
			d._forgetListing()
			d._expire()
			d.forgot = time.Now()
		}
		return false
	}
	d._delObject(leaf)
	return true
}

// dropNode removes f, which was removed or replaced, if it is still there.
func (d *Dir) dropNode(f *File) {
	leaf := f.Name()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.items[leaf] == Node(f) {
		d._delObject(leaf)
	}
}

// _delObject is delObject. Call with d.mu held.
func (d *Dir) _delObject(leaf string) {
	d._ownChange(leaf)
	delete(d.items, leaf)
	delete(d.dropped, leaf)
	if d.virtual == nil {
		d.virtual = make(map[string]vState)
	}
	if _, found := d.virtual[leaf]; !found {
		d.addVirtual(1)
	}
	d.virtual[leaf] = vDel
	fs.Debugf(d.path, "Added virtual directory entry %v: %q", vDel, leaf)
}

// DelVirtual removes an object from the directory listing
//
// It marks it as removed until it has confirmed the object is missing when the
// directory entries are re-read in.
//
// This is used to remove directory entries after things have been deleted or
// renamed but before we've had confirmation from the backend.
func (d *Dir) DelVirtual(leaf string) {
	d.delObject(leaf)
}

// _readDir reads the directory and sets d.items unless they are fresh. Call with
// d.mu held; it is released while the remote is asked, so that a slow folder
// holds up nobody else. Readers of one folder share a listing.
//
// If ctx ends the listing goes on for the others.
func (d *Dir) _readDir(ctx context.Context) error {
	for {
		when := time.Now()
		age, stale, epoch := d._readState(when)
		if stale && d._waitForRefresh() {
			when = time.Now()
			age, stale, epoch = d._readState(when)
		}
		if !stale {
			return nil
		}
		read := d.listing
		if read == nil || !d._joinable(read) {
			if age != 0 {
				fs.Debugf(d.path, "Re-reading directory (%v old)", age)
			}
			read = &dirRead{path: d.path, epoch: epoch, started: when, done: make(chan struct{})}
			d.listing = read
			go d.list(read)
		}
		d.mu.Unlock()
		var err error
		select {
		case <-read.done:
			err = read.err
		case <-ctx.Done():
			err = ctx.Err()
		case <-d.vfs.ctx.Done():
			err = d.vfs.ctx.Err()
		}
		d.mu.Lock()
		if err != nil || d.merged == read {
			return err
		}
		// Forgotten or overtaken before this reader had the lock again.
	}
}

// list asks the remote for the entries of read and merges them into d.items.
func (d *Dir) list(read *dirRead) {
	entries, err := list.DirSorted(d.vfs.ctx, d.f, false, read.path)
	d.mu.Lock()
	defer d.mu.Unlock()
	read.err = d._mergeRead(read, entries, err)
	if d.listing == read {
		d.listing = nil
	}
	close(read.done)
}

// _mergeRead merges the answer to read into d.items. Call with d.mu held.
func (d *Dir) _mergeRead(read *dirRead, entries fs.DirEntries, err error) error {
	if (errors.Is(err, fs.ErrorDirNotFound) || errors.Is(err, os.ErrNotExist)) && d.isMoving() || err != nil && d.path != read.path {
		return errDirReadInvalidated // it has another name there already
	} else if errors.Is(err, fs.ErrorDirNotFound) && !d.seen {
		// We treat directory not found as empty because we
		// create directories on the fly
	} else if err != nil {
		if errors.Is(err, fs.ErrorDirNotFound) {
			// Not the cause: a mount would translate it to ENOENT, which
			// programs take for a deletion. Logging d would lock d.mu again.
			err = errRootMissing
			if !d.missing { // a scan of the mount would log it for every folder
				fs.Errorf(nil, "Dir.ReadDir failed: %v", err)
			}
			d.missing = true
		}
		return err
	} else {
		d._sawRoot()
	}
	if d.path != read.path {
		return errDirReadInvalidated
	}
	if d.vfs.Opt.BlockNormDupes { // do this only if requested, as it will have a performance hit
		ci := fs.GetConfig(d.vfs.ctx)

		// sort entries such that NFD comes before NFC of same name
		sort.Slice(entries, func(i, j int) bool {
			if entries[i] != entries[j] && fs.DirEntryType(entries[i]) == fs.DirEntryType(entries[j]) && norm.NFC.String(entries[i].Remote()) == norm.NFC.String(entries[j].Remote()) {
				if norm.NFD.IsNormalString(entries[i].Remote()) && !norm.NFD.IsNormalString(entries[j].Remote()) {
					return true
				}
			}
			return entries.Less(i, j)
		})

		// detect dupes, remove them from the list and log an error
		normalizedNames := make(map[string]struct{}, entries.Len())
		filteredEntries := make(fs.DirEntries, 0)
		for _, e := range entries {
			normName := fmt.Sprintf("%s-%T", operations.ToNormal(e.Remote(), !ci.NoUnicodeNormalization, (ci.IgnoreCaseSync || d.vfs.Opt.CaseInsensitive)), e) // include type to track objects and dirs separately
			_, found := normalizedNames[normName]
			if found {
				fs.Errorf(e.Remote(), "duplicate normalized names detected - skipping")
				continue
			}
			normalizedNames[normName] = struct{}{}
			filteredEntries = append(filteredEntries, e)
		}
		entries = filteredEntries
	}

	if overtaken, err := d._beginReadPublication(read.started, read.epoch); overtaken || err != nil {
		return err
	}
	if err := d._readDirFromEntries(entries, nil, read.started, read.epoch); err != nil {
		return err
	}
	return d._publishRead(read, time.Now())
}

// update d.items for each dir in the DirTree below this one and
// set the last read time - must be called with the lock held
func (d *Dir) _readDirFromDirTree(dirTree dirtree.DirTree, when time.Time, epoch uint64) error {
	d._sawRoot()
	overtaken, err := d._beginReadPublication(when, epoch)
	if err != nil {
		return err
	}
	if overtaken {
		// Only for the folders below, if they are still the same.
		for _, entry := range dirTree[d.path] {
			item, _ := entry.(fs.Directory)
			dir, _ := d.items[path.Base(entry.Remote())].(*Dir)
			if item == nil || dir == nil {
				continue
			}
			dir.mu.Lock()
			if dir.entry.ID() == item.ID() {
				err = dir._readDirFromDirTree(dirTree, when, epoch)
			}
			dir.mu.Unlock()
			if err != nil {
				return err
			}
		}
		return nil
	}
	if err := d._readDirFromEntries(dirTree[d.path], dirTree, when, epoch); err != nil {
		return err
	}
	return d._publishRead(&dirRead{path: d.path, epoch: epoch, started: when}, when)
}

// Remove the virtual directory entry leaf
func (d *Dir) _deleteVirtual(name string) {
	virtualState, ok := d.virtual[name]
	if !ok {
		return
	}
	delete(d.virtual, name)
	d.addVirtual(-1)
	if len(d.virtual) == 0 {
		d.virtual = nil
	}
	fs.Debugf(d.path, "Removed virtual directory entry %v: %q", virtualState, name)
}

// Purge virtual entries assuming the directory has just been re-read
//
// Remove all the entries except:
//
// 1) vDirAdd on remotes which can't have empty directories. These will remain
// virtual as long as the directory is empty. When the directory becomes real
// (ie files are added) the virtual directory will be removed. This means that
// directories will disappear when the last file is deleted which is probably
// OK.
//
// 2) vFileAdd that are being written or uploaded
func (d *Dir) _purgeVirtual() {
	canHaveEmptyDirectories := d.f.Features().CanHaveEmptyDirectories
	for name, virtualState := range d.virtual {
		if _, localOnly := d.local[name]; localOnly {
			// A local overlay entry is the only copy of held bytes.
			continue
		}
		switch virtualState {
		case vAddDir:
			if canHaveEmptyDirectories {
				// if remote can have empty directories then a
				// new dir will be read in the listing
				d._deleteVirtual(name)
				//} else {
				// leave the empty directory marker
			}
		case vAddFile:
			// Delete all virtual file adds that have finished uploading
			node, ok := d.items[name]
			if !ok {
				// if the object has disappeared somehow then remove the virtual
				d._deleteVirtual(name)
				continue
			}
			f, ok := node.(*File)
			if !ok {
				// if the object isn't a file then remove the virtual as it is wrong
				d._deleteVirtual(name)
				continue
			}
			if f.writingInProgress() {
				// if writing in progress then leave virtual
				continue
			}
			if d.vfs.Opt.CacheMode >= vfscommon.CacheModeMinimal && d.vfs.cache.InUse(f.CachePath()) {
				// if object in use or dirty then leave virtual
				continue
			}
			d._deleteVirtual(name)
		default:
			d._deleteVirtual(name)
		}
	}
}

// Manage the virtuals in a listing
//
// This keeps a record of the names listed in this directory so far
type manageVirtuals map[string]struct{}

// Create a new manageVirtuals and purge the d.virtuals of any entries which can
// be removed.
//
// must be called with the Dir lock held
func (d *Dir) _newManageVirtuals() manageVirtuals {
	tv := make(manageVirtuals)
	d._purgeVirtual()
	return tv
}

// This should be called for every entry added to the directory
//
// It returns true if this entry should be skipped.
//
// must be called with the Dir lock held
func (mv manageVirtuals) add(d *Dir, name string) bool {
	// Keep a record of all names listed
	mv[name] = struct{}{}
	// Remove virtuals if possible
	switch d.virtual[name] {
	case vAddFile, vAddDir:
		// item was added to the dir but since it is found in a
		// listing is no longer virtual
		d._deleteVirtual(name)
	case vDel:
		// item is deleted from the dir so skip it
		return true
	case vOK:
	}
	return false
}

// This should be called after the directory entry is read to update d.items
// with virtual entries
//
// must be called with the Dir lock held
func (mv manageVirtuals) end(d *Dir) {
	// delete unused d.items
	for name := range d.items {
		_, changed := d.own[name] // the listing may be older than the change
		if _, ok := mv[name]; !ok && !changed {
			// name was previously in the directory but wasn't found
			// in the current listing
			switch d.virtual[name] {
			case vAddFile, vAddDir:
				// virtually added so leave virtual item
			default:
				if dir, ok := d.items[name].(*Dir); ok && dir.ForgetAll() {
					// a file in it, not sent yet, makes the folder again
					continue
				}
				// otherwise delete it
				if f, ok := d.items[name].(*File); ok {
					d._drop(name, f)
				}
				delete(d.items, name)
			}
		}
	}
	// delete unused d.virtual~s
	for name, virtualState := range d.virtual {
		if _, ok := mv[name]; !ok {
			// name exists as a virtual but isn't in the current
			// listing so if it is a virtual delete we can remove it
			// as it is no longer needed.
			if virtualState == vDel {
				d._deleteVirtual(name)
			}
		}
	}
}

// update d.items and if dirTree is not nil update each dir in the DirTree below this one and
// set the last read time - must be called with the lock held
//
// when is the time at which the reading of the entries started
func (d *Dir) _readDirFromEntries(entries fs.DirEntries, dirTree dirtree.DirTree, when time.Time, epoch uint64) error {
	var err error
	for leaf, changed := range d.own {
		if changed.Before(when) {
			delete(d.own, leaf)
		}
	}
	mv := d._newManageVirtuals()
	for _, entry := range entries {
		name := path.Base(entry.Remote())
		if d.vfs.Opt.Links {
			name, _ = strings.CutSuffix(name, fs.LinkSuffix)
		}
		// Check after removing the suffix so "...rclonelink" can't
		// become an entry called ".."
		if name == "" || name == "." || name == ".." {
			continue
		}
		if _, localOnly := d.local[name]; localOnly {
			// The local overlay is the readable copy; the remote entry under
			// the same leaf must not displace it.
			mv[name] = struct{}{}
			continue
		}
		_, changed := d.own[name]       // the listing may be older than the change
		_, arriving := d.arriving[name] // a second node for it would get changes which the first one does not know
		if arriving {
			d.arriving[name] = true
		}
		if changed || arriving {
			mv[name] = struct{}{}
			continue
		}
		node := d.items[name]
		if mv.add(d, name) {
			continue
		}
		switch item := entry.(type) {
		case fs.Object:
			obj := item
			// Reuse old file value if it exists
			if f := d.dropped[name].Value(); f != nil && node == nil && f.inDir(d) {
				node = f
			}
			if file, ok := node.(*File); !ok || !file.setObjectNoUpdate(obj) {
				node = newFile(d, d.path, obj, name)
			}
		case fs.Directory:
			// Reuse old dir value if it exists
			if node == nil || !node.IsDir() {
				node = newDir(d.vfs, d.f, d, item)
			}
			dir := node.(*Dir)
			modTime := item.ModTime(d.vfs.ctx)
			dir.mu.Lock()
			dir.modTimeMu.Lock()
			dir.modTime, dir.remoteModTime = modTime, modTime
			dir.modTimeMu.Unlock()
			if dir.path == item.Remote() { // or it was moved after the listing
				dir.entry = item
			}
			if dirTree != nil {
				err = dir._readDirFromDirTree(dirTree, when, epoch)
			}
			dir.mu.Unlock()
			if err != nil {
				return err
			}
		default:
			err = fmt.Errorf("unknown type %T", item)
			fs.Errorf(d, "readDir error: %v", err)
			return err
		}
		d.items[name] = node
	}
	if d.isMoving() { // the local backend leaves out what it doesn't find any more
		for name := range d.items {
			mv[name] = struct{}{}
		}
	}
	mv.end(d)
	// The others stay as long as somebody has them: a remote that moves a
	// directory file by file does not list all of them meanwhile.
	maps.DeleteFunc(d.dropped, func(leaf string, f weak.Pointer[File]) bool {
		_, ok := d.items[leaf]
		return ok || f.Value() == nil
	})
	return nil
}

// readDirTree forces a refresh of the complete directory tree
func (d *Dir) readDirTree() error {
	d.mu.RLock()
	f, path := d.f, d.path
	when := time.Now()
	_, _, epoch := d._readState(when)
	d.mu.RUnlock()
	fs.Debugf(path, "Reading directory tree")
	dt, err := walk.NewDirTree(d.vfs.ctx, f, path, false, -1)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.path != path {
		return errDirReadInvalidated
	}
	err = d._readDirFromDirTree(dt, when, epoch)
	if err != nil {
		return err
	}
	fs.Infof(d.vfs.f, "Refreshed the directory cache below %q: %d folders in %v", d.path, len(dt), time.Since(when).Round(time.Millisecond))
	return nil
}

// readDir forces a refresh of the directory
func (d *Dir) readDir() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d._expire()
	return d._readDir(d.vfs.ctx)
}

// jsonErrorf formats the string according to a format specifier and
// returns the resulting string as a JSON blob with key "error"
func jsonErrorf(format string, a ...any) []byte {
	errMsg := fmt.Sprintf(format, a...)
	jsonBlob, _ := json.MarshalIndent(map[string]string{"error": errMsg}, "", "\t")
	return jsonBlob
}

// stat a single metadata item in the directory
//
// Returns true if it is a metadata name
func (d *Dir) statMetadata(leaf, baseLeaf string) (metaNode Node, err error) {
	// Find original file - note that this is recursing into statOnce()
	node, err := d.statOnce(baseLeaf)
	if err != nil {
		return node, err
	}
	// Read the metadata from the original entry into a JSON dump
	entry := node.DirEntry()
	var metadataDump []byte
	if entry != nil {
		metadata, err := fs.GetMetadata(d.vfs.ctx, entry)
		if err != nil {
			metadataDump = jsonErrorf("failed to read metadata: %v", err)
		} else if metadata == nil {
			metadataDump = []byte("{}") // no metadata to read
		} else {
			metadataDump, err = json.MarshalIndent(metadata, "", "\t")
			if err != nil {
				metadataDump = jsonErrorf("failed to write metadata: %v", err)
			}
		}
	} else {
		metadataDump = []byte("{}") // no metadata yet when an object is being written
	}
	// Make a memory based file with metadataDump in
	remote := path.Join(d.path, leaf)
	o := object.NewMemoryObject(remote, node.ModTime(), metadataDump)
	f := newFile(d, d.path, o, leaf)
	// Base the metadata inode number off the real file inode number
	// to keep it constant
	f.inode = node.Inode() ^ (1 << 63)
	return f, nil
}

// stat a single item in the directory
//
// returns ENOENT if not found.
// returns a custom error if directory on a case-insensitive file system
// contains files with names that differ only by case.
//
// A read of the directory crossed by a namespace event is repeated.
func (d *Dir) stat(leaf string) (node Node, err error) {
	start := time.Now()
	for attempt := 1; ; attempt++ {
		node, err = d.statOnce(leaf)
		if !d.vfs.retryDirRead(attempt, start, err) {
			return node, err
		}
	}
}

// statOnce is stat without the repetition
func (d *Dir) statOnce(leaf string) (Node, error) {
	d.mu.Lock()
	err := d._readDir(d.vfs.ctx)
	if err != nil {
		// An exact pending path may resolve from trusted overlay metadata even
		// when the origin listing fails. The directory itself stays stale and
		// its listing is never reported as successfully read.
		if node, ok := d._localStatLocked(leaf); ok {
			d.mu.Unlock()
			return node, nil
		}
		d.mu.Unlock()
		return nil, err
	}
	item, ok := d.items[leaf]
	d.mu.Unlock()

	// Look for a metadata file
	if !ok {
		if baseLeaf, found := d.vfs.isMetadataFile(leaf); found {
			node, err := d.statMetadata(leaf, baseLeaf)
			if err != nil {
				return nil, err
			}
			// Add metadata file to directory as virtual object
			d.addObject(node)
			return node, nil
		}
	}

	ci := fs.GetConfig(d.vfs.ctx)
	normUnicode := !ci.NoUnicodeNormalization
	normCase := ci.IgnoreCaseSync || d.vfs.Opt.CaseInsensitive
	if !ok && (normUnicode || normCase) {
		leafNormalized := operations.ToNormal(leaf, normUnicode, normCase) // this handles both case and unicode normalization
		d.mu.Lock()
		for name, node := range d.items {
			if operations.ToNormal(name, normUnicode, normCase) == leafNormalized {
				if ok {
					// duplicate normalized match is an error
					d.mu.Unlock()
					return nil, fmt.Errorf("duplicate filename %q detected with case/unicode normalization settings", leaf)
				}
				// found a normalized match
				ok = true
				item = node
			}
		}
		d.mu.Unlock()
	}

	if !ok {
		return nil, ENOENT
	}
	return item, nil
}

// Check to see if a directory is empty
func (d *Dir) isEmpty() (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	err := d._readDirRetry(d.vfs.ctx)
	if err != nil {
		return false, err
	}
	return len(d.items) == 0, nil
}

// ModTime returns the modification time of the directory
func (d *Dir) ModTime() time.Time {
	d.modTimeMu.Lock()
	defer d.modTimeMu.Unlock()
	// fs.Debugf(d.path, "Dir.ModTime %v", d.modTime)
	return d.modTime
}

// fileModTime returns the modification time of the files in the directory if
// NoModTime is set.
//
// It is not ModTime, or a change of one file in the directory would look like a
// change of all of them.
func (d *Dir) fileModTime() time.Time {
	d.modTimeMu.Lock()
	defer d.modTimeMu.Unlock()
	return d.remoteModTime
}

// Size of the directory
func (d *Dir) Size() int64 {
	return 0
}

// SetModTime sets the modTime for this dir
func (d *Dir) SetModTime(modTime time.Time) error {
	if d.vfs.Opt.ReadOnly {
		return EROFS
	}
	d.modTimeMu.Lock()
	d.modTime = modTime
	d.modTimeMu.Unlock()
	return nil
}

func (d *Dir) cachedDir(relativePath string) (dir *Dir) {
	dir, _ = d.cachedNode(relativePath).(*Dir)
	return
}

func (d *Dir) cachedNode(relativePath string) Node {
	segments := strings.Split(strings.Trim(relativePath, "/"), "/")
	var node Node = d
	for _, s := range segments {
		if s == "" {
			continue
		}
		if dir, ok := node.(*Dir); ok {
			dir.mu.Lock()
			node = dir.items[s]
			dir.mu.Unlock()

			if node != nil {
				continue
			}
		}
		return nil
	}

	return node
}

// Stat looks up a specific entry in the receiver.
//
// Stat should return a Node corresponding to the entry.  If the
// name does not exist in the directory, Stat should return ENOENT.
//
// Stat need not to handle the names "." and "..".
func (d *Dir) Stat(name string) (node Node, err error) {
	return d.StatContext(d.vfs.ctx, name)
}

// StatContext is Stat for a caller that no longer waits for a server that is
// away when ctx ends. The callers of stat do not wait, as they can hold up others.
func (d *Dir) StatContext(ctx context.Context, name string) (node Node, err error) {
	// fs.Debugf(path, "Dir.Stat")
	start := time.Now()
	node, err = d.stat(name)
	if err != nil && d.vfs.lookupOutage > 0 && serverIsAway(err) {
		d.mu.Lock()
		err = d._outlast(ctx, err, start, d.vfs.lookupOutage)
		d.mu.Unlock()
		if err == nil {
			node, err = d.stat(name)
		}
	}
	if err != nil {
		if err != ENOENT && ctx.Err() == nil {
			fs.Errorf(d, "Dir.Stat error: %v", err)
		}
		return nil, err
	}
	// fs.Debugf(path, "Dir.Stat OK")
	return node, nil
}

// ReadDirAll reads the contents of the directory sorted
func (d *Dir) ReadDirAll() (items Nodes, err error) {
	return d.ReadDirAllContext(d.vfs.ctx)
}

// ReadDirAllContext is ReadDirAll for a reader that no longer waits for a
// server that is away when ctx ends.
func (d *Dir) ReadDirAllContext(ctx context.Context) (items Nodes, err error) {
	// fs.Debugf(d.path, "Dir.ReadDirAll")
	d.mu.Lock()
	err = d._readDirWait(ctx)
	if err != nil {
		fs.Debugf(d.path, "Dir.ReadDirAll error: %v", err)
		d.mu.Unlock()
		return nil, err
	}
	for _, item := range d.items {
		items = append(items, item)
	}
	d.mu.Unlock()
	sort.Sort(items)
	// fs.Debugf(d.path, "Dir.ReadDirAll OK with %d entries", len(items))
	return items, nil
}

// accessModeMask masks off the read modes from the flags
const accessModeMask = (os.O_RDONLY | os.O_WRONLY | os.O_RDWR)

// Open the directory according to the flags provided
func (d *Dir) Open(flags int) (fd Handle, err error) {
	rdwrMode := flags & accessModeMask
	if rdwrMode != os.O_RDONLY {
		fs.Errorf(d, "Can only open directories read only")
		return nil, EPERM
	}
	return newDirHandle(d), nil
}

// checkName returns EINVAL if name isn't a single safe path element,
// that is it is empty, "." or "..", or contains a "/".
//
// Such a name can't be a child of the directory and would make a node
// whose path is outside it (or outside the VFS root, since at the root
// path.Join("", "..") preserves the "..").
func (d *Dir) checkName(name string) error {
	if err := sanitize.Leaf(name); err != nil {
		fs.Errorf(d, "Refusing unsafe name: %v", err)
		return EINVAL
	}
	return nil
}

// Create makes a new file node
//
// It returns EINVAL if name isn't a single safe path element.
func (d *Dir) Create(name string, flags int) (*File, error) {
	// fs.Debugf(path, "Dir.Create")
	if err := d.checkName(name); err != nil {
		return nil, err
	}
	// Return existing node if one exists
	node, err := d.stat(name)
	switch err {
	case ENOENT:
		// not found, carry on
	case nil:
		// found so check what it is
		if node.IsFile() {
			return node.(*File), err
		}
		return nil, EEXIST // EISDIR would be better but we don't have that
	default:
		// a different error - report
		fs.Errorf(d, "Dir.Create stat failed: %v", err)
		return nil, err
	}
	// node doesn't exist so create it
	if d.vfs.Opt.ReadOnly {
		return nil, EROFS
	}
	if err = d.SetModTime(time.Now()); err != nil {
		fs.Errorf(d, "Dir.Create failed to set modtime on parent dir: %v", err)
		return nil, err
	}
	// This gets added to the directory when the file is opened for write
	d.mu.Lock()
	defer d.mu.Unlock()
	f := newFile(d, d.path, nil, name)
	d._drop(name, f) // until then a rename of d takes it along
	return f, nil
}

// Mkdir creates a new directory
//
// It returns EINVAL if name isn't a single safe path element.
func (d *Dir) Mkdir(name string) (*Dir, error) {
	if d.vfs.Opt.ReadOnly {
		return nil, EROFS
	}
	if err := d.checkName(name); err != nil {
		return nil, err
	}
	var dirPath string
	defer d.vfs.beginRename(func() []string {
		dirPath = path.Join(d.Path(), name)
		return []string{dirPath}
	})()
	node, err := d.stat(name)
	switch err {
	case ENOENT:
		// not found, carry on
	case nil:
		// found so check what it is
		if node.IsDir() {
			return node.(*Dir), err
		}
		return nil, EEXIST
	default:
		// a different error - report
		fs.Errorf(d, "Dir.Mkdir failed to read directory: %v", err)
		return nil, err
	}
	// fs.Debugf(dirPath, "Dir.Mkdir")
	err = d.f.Mkdir(d.vfs.ctx, dirPath)
	if err != nil {
		fs.Errorf(d, "Dir.Mkdir failed to create directory: %v", err)
		return nil, err
	}
	fsDir := fs.NewDir(dirPath, time.Now())
	dir := newDir(d.vfs, d.f, d, fsDir)
	d.addNode(dir, true)
	if err = d.SetModTime(time.Now()); err != nil {
		fs.Errorf(d, "Dir.Mkdir failed to set modtime on parent dir: %v", err)
		return nil, err
	}
	// fs.Debugf(dirPath, "Dir.Mkdir OK")
	return dir, nil
}

// Remove the directory
func (d *Dir) Remove() error {
	if d.vfs.Opt.ReadOnly {
		return EROFS
	}
	defer d.vfs.keepPath(d.Path)()
	return d.remove()
}

// remove is Remove. Call while its path is kept.
func (d *Dir) remove() error {
	d.mu.RLock()
	parent, dirPath, removed := d.parent, d.path, d.removed
	d.mu.RUnlock()
	if removed { // and another directory may have its name
		return ENOENT
	}
	if d.vfs.cache != nil && d.vfs.cache.GuardHeldInTree(dirPath) {
		fs.Errorf(d, "Dir.Remove refused: protected held local ancestry")
		return EPERM
	}
	// Check directory is empty first
	empty, err := d.isEmpty()
	if err != nil {
		fs.Errorf(d, "Dir.Remove dir error: %v", err)
		return err
	}
	if !empty {
		fs.Errorf(d, "Dir.Remove not empty")
		return ENOTEMPTY
	}
	// remove directory
	done := d.vfs.namespace.removes(parent, dirPath, d.DirEntry())
	err = d.f.Rmdir(d.vfs.ctx, dirPath)
	if err != nil {
		done(false)
		fs.Errorf(d, "Dir.Remove failed to remove directory: %v", err)
		if errors.Is(err, fs.ErrorDirectoryNotEmpty) {
			return ENOTEMPTY
		}
		return err
	}
	// The directory is gone, so no listing will resolve its virtual
	// entries, which can only be deletes as it was empty. They must be
	// removed now, or they will be counted in every parent and
	// cache forgets blocked as a consequence
	d.mu.Lock()
	for leaf := range d.virtual {
		d._deleteVirtual(leaf)
	}
	d.seen, d.removed = false, parent != nil // the root can come back
	d.mu.Unlock()
	// Remove the item from the parent directory listing
	if parent != nil {
		parent.delObject(d.Name())
	}
	done(true)
	return nil
}

// RemoveAll removes the directory and any contents recursively
func (d *Dir) RemoveAll() error {
	if d.vfs.Opt.ReadOnly {
		return EROFS
	}
	// Remove contents of the directory
	nodes, err := d.ReadDirAll()
	if err != nil {
		fs.Errorf(d, "Dir.RemoveAll failed to read directory: %v", err)
		return err
	}
	for _, node := range nodes {
		err = node.RemoveAll()
		if err != nil {
			fs.Errorf(node.Path(), "Dir.RemoveAll failed to remove: %v", err)
			return err
		}
	}
	return d.Remove()
}

// DirEntry returns the underlying fs.DirEntry
func (d *Dir) DirEntry() (entry fs.DirEntry) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.entry
}

// RemoveName removes the entry with the given name from the receiver,
// which must be a directory.  The entry to be removed must be a directory
// if isDir is set (rmdir), otherwise a file (unlink), as another client may
// have replaced it by the other kind.
func (d *Dir) RemoveName(name string, isDir bool) error {
	if d.vfs.Opt.ReadOnly {
		return EROFS
	}
	// fs.Debugf(path, "Dir.Remove")
	defer d.vfs.keepPath(func() string { return path.Join(d.Path(), name) })()
	node, err := d.stat(name)
	if err != nil {
		fs.Errorf(d, "Dir.Remove error: %v", err)
		return err
	}
	switch {
	case isDir && !node.IsDir():
		return ENOTDIR
	case !isDir && node.IsDir():
		return EISDIR
	}
	if err = d.SetModTime(time.Now()); err != nil {
		fs.Errorf(d, "Dir.Remove failed to set modtime on parent dir: %v", err)
		return err
	}
	if dir, ok := node.(*Dir); ok {
		return dir.remove()
	}
	return node.(*File).remove()
}

// expect keeps leaf, which a rename will give to an entry, out of listings until
// done is called. If the rename failed and a listing had leaf, the next reader
// lists the directory again. Not otherwise: a rename whose answer was lost is
// repeated, which works only if the entry is not found under its new name.
func (d *Dir) expect(leaf string) (done func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.arriving == nil {
		d.arriving = make(map[string]bool)
	}
	d.arriving[leaf] = false
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		listed := d.arriving[leaf]
		delete(d.arriving, leaf)
		if listed && d.items[leaf] == nil {
			d._expire()
			d.forgot = time.Now()
		}
	}
}

// Rename the file
//
// It returns EINVAL if newName isn't a single safe path element.
func (d *Dir) Rename(oldName, newName string, destDir *Dir) error {
	// fs.Debugf(d, "BEFORE\n%s", d.dump())
	if d.vfs.Opt.ReadOnly {
		return EROFS
	}
	if err := destDir.checkName(newName); err != nil {
		return err
	}
	var oldPath, newPath string
	defer d.vfs.beginRename(func() []string {
		oldPath, newPath = path.Join(d.Path(), oldName), path.Join(destDir.Path(), newName)
		return []string{oldPath, newPath}
	})()
	// fs.Debugf(oldPath, "Dir.Rename to %q", newPath)
	oldNode, err := d.stat(oldName)
	if err != nil {
		fs.Errorf(oldPath, "Dir.Rename error: %v", err)
		return err
	}
	// oldName may only match oldNode with case or unicode normalization
	oldLeaf := oldNode.Name()
	if d.vfs.cache != nil && d.vfs.cache.GuardHeldInTree(oldPath) {
		fs.Errorf(oldPath, "Dir.Rename refused: protected held local generation")
		return EPERM
	}
	// Any held item, guarded or not, keeps its name: a rename onto it would
	// overwrite its cached bytes. One that was cut off waits for a complete file.
	if d.vfs.cache != nil && (d.vfs.cache.HeldInTree(newPath) && !(oldNode.IsFile() && d.vfs.cache.CompletesCutOff(oldPath, newPath)) || d.vfs.cache.InConflict(newPath)) {
		fs.Errorf(oldPath, "Dir.Rename refused: target is a held local generation")
		return EPERM
	}
	var renameErr error // after the folder has moved
	switch x := oldNode.DirEntry().(type) {
	case nil:
		if oldFile, ok := oldNode.(*File); ok {
			if err = oldFile.rename(d.vfs.ctx, destDir, newName); err != nil {
				fs.Errorf(oldPath, "Dir.Rename error: %v", err)
				return err
			}
		} else {
			fs.Errorf(oldPath, "Dir.Rename can't rename open file that is not a vfs.File")
			return EPERM
		}
	case fs.Object:
		if oldFile, ok := oldNode.(*File); ok {
			if err = oldFile.rename(d.vfs.ctx, destDir, newName); err != nil {
				fs.Errorf(oldPath, "Dir.Rename error: %v", err)
				return err
			}
		} else {
			err := fmt.Errorf("Fs %q can't rename file that is not a vfs.File", d.f)
			fs.Errorf(oldPath, "Dir.Rename error: %v", err)
			return err
		}
	case fs.Directory:
		features := d.f.Features()
		if features.DirMove == nil && features.Move == nil && features.Copy == nil {
			err := fmt.Errorf("Fs %q can't rename directories (no DirMove, Move or Copy)", d.f)
			fs.Errorf(oldPath, "Dir.Rename error: %v", err)
			return err
		}
		// Only an empty directory is replaced, and it goes first: DirMove would
		// merge both file by file and delete the directory of unsent files.
		if node, err := destDir.stat(newName); err == nil && node != oldNode {
			if target, ok := node.(*Dir); ok {
				if err := target.remove(); err != nil {
					fs.Errorf(oldPath, "Dir.Rename error: %v", err)
					return err
				}
			}
		}
		defer destDir.expect(newName)()
		srcRemote := x.Remote()
		dstRemote := newPath
		var pause *vfscache.Pause
		if d.vfs.cache != nil {
			pause = d.vfs.cache.PauseDirUploads(oldPath)
			defer pause.Resume()
			if err = pause.RecordDirMove(oldPath, newPath); err != nil {
				fs.Errorf(oldPath, "Dir.Rename error: %v", err)
				return err
			}
		}
		if oldDir, ok := oldNode.(*Dir); ok {
			oldDir.setMoving(1)
			defer oldDir.setMoving(-1)
		}
		err = operations.DirMove(d.vfs.ctx, d.f, srcRemote, dstRemote)
		if err != nil {
			fs.Errorf(oldPath, "Dir.Rename error: %v", err)
			return err
		}
		newDir := fs.NewDirCopy(d.vfs.ctx, x).SetRemote(newPath)
		// Update the node with the new details
		if oldNode != nil {
			if oldDir, ok := oldNode.(*Dir); ok {
				fs.Debugf(x, "Updating dir with %v %p", newDir, oldDir)
				renameErr = oldDir.rename(destDir, newDir, pause)
			}
		}
	default:
		err = fmt.Errorf("unknown type %T", oldNode)
		fs.Errorf(oldPath, "Dir.Rename error: %v", err)
		return err
	}

	// Show moved - delete from old dir and add to new
	d.delNode(oldLeaf, oldNode)
	destDir.addNode(oldNode, true)
	now := time.Now()
	for _, dir := range []*Dir{d, destDir} {
		if err := dir.SetModTime(now); err != nil { // the rename is done, so don't return it
			fs.Errorf(dir, "Dir.Rename failed to set modtime on parent dir: %v", err)
		}
	}

	// fs.Debugf(newPath, "Dir.Rename renamed from %q", oldPath)
	// fs.Debugf(d, "AFTER\n%s", d.dump())
	if renameErr != nil {
		fs.Errorf(oldPath, "Dir.Rename error: %v", renameErr)
	}
	return renameErr
}

// Sync the directory
//
// Note that we don't do anything except return OK
func (d *Dir) Sync() error {
	return nil
}

// VFS returns the instance of the VFS
func (d *Dir) VFS() *VFS {
	// No locking required
	return d.vfs
}

// Fs returns the Fs that the Dir is on
func (d *Dir) Fs() fs.Fs {
	// No locking required
	return d.f
}

// Truncate changes the size of the named file.
func (d *Dir) Truncate(size int64) error {
	return ENOSYS
}
