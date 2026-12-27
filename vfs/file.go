package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"slices"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/log"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// The File object is tightly coupled to the Dir object. Since they
// both have locks there is plenty of potential for deadlocks. In
// order to mitigate this, we use the following conventions
//
// File may **only** call these methods from Dir with the File lock
// held.
//
//     Dir.Fs
//     Dir.VFS
//
// (As these are read only and do not need to take the Dir mutex.)
//
// File may **not** call any other Dir methods with the File lock
// held. This preserves total lock ordering and makes File subordinate
// to Dir as far as locking is concerned, preventing deadlocks.
//
// File may **not** read any members of Dir directly.

// File represents a file or a symlink
type File struct {
	aux                   // values attached by users of the VFS
	inode uint64          // inode number - read only
	size  atomic.Int64    // size of file
	ctx   context.Context // context for VFS operations - read only

	muRW sync.Mutex // synchronize RWFileHandle.openPending(), RWFileHandle.close() and File.Remove

	applyMu sync.Mutex // held during a request to set the time - take it before Dir.mu and mu

	mu               sync.RWMutex                    // protects the following
	d                *Dir                            // parent directory
	dPath            string                          // path of parent directory. NB dir rename means all Files are flushed
	o                fs.Object                       // NB o may be nil if file is being written
	leaf             string                          // leaf name of the object
	writers          []Handle                        // writers for this file
	virtualModTime   *time.Time                      // modtime for backends with Precision == fs.ModTimeNotSupported
	pendingModTime   time.Time                       // will be applied once o becomes available, i.e. after file was written
	pendingRenameFun func(ctx context.Context) error // will be run/renamed after all writers close
	nwriters         atomic.Int32                    // len(writers) and those which are being opened
	nreaders         atomic.Int32                    // open ReadFileHandles
	removing         atomic.Bool                     // Remove has mu or waits for it
	appendMode       bool                            // file was opened with O_APPEND
	isLink           bool                            // file represents a symlink
	gone             bool                            // removed or replaced, the path belongs to another file
}

// newFile creates a new File
//
// o may be nil
func newFile(d *Dir, dPath string, o fs.Object, leaf string) *File {
	f := &File{
		d:     d,
		dPath: dPath,
		o:     o,
		leaf:  leaf,
		inode: newInode(),
		ctx:   d.vfs.ctx,
	}
	if o != nil {
		f.size.Store(o.Size())
	}
	f._setIsLink()
	return f
}

// Set whether this is a link or not based on f.o
func (f *File) _setIsLink() {
	if f.o == nil {
		return
	}
	f.isLink = f.d.vfs.Opt.Links && strings.HasSuffix(f.o.Remote(), fs.LinkSuffix)
}

// String converts it to printable
func (f *File) String() string {
	if f == nil {
		return "<nil *File>"
	}
	return f.Path()
}

// IsFile returns true for File - satisfies Node interface
func (f *File) IsFile() bool {
	return true
}

// IsDir returns false for File - satisfies Node interface
func (f *File) IsDir() bool {
	return false
}

// IsSymlink returns true for symlinks when --links is enabled
func (f *File) IsSymlink() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.isLink
}

// setSymlink marks this File as being a symlink
func (f *File) setSymlink() {
	f.mu.Lock()
	f.isLink = true
	f.mu.Unlock()
}

// Mode bits of the file or directory - satisfies Node interface
func (f *File) Mode() (mode os.FileMode) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.isLink {
		mode = os.FileMode(f.d.vfs.Opt.LinkPerms)
	} else {
		mode = os.FileMode(f.d.vfs.Opt.FilePerms)
		if f.appendMode {
			mode |= os.ModeAppend
		}
	}
	return mode
}

// Name (base) of the directory - satisfies Node interface
func (f *File) Name() (name string) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.leaf
}

// _path returns the full path of the file
// use when lock is held
func (f *File) _path() string {
	return path.Join(f.dPath, f.leaf)
}

// Path returns the full path of the file
func (f *File) Path() string {
	f.mu.RLock()
	dPath, leaf := f.dPath, f.leaf
	f.mu.RUnlock()
	return path.Join(dPath, leaf)
}

// _fixCachePath returns fullPath with the fs.LinkSuffix added if appropriate
// use when lock is held
func (f *File) _fixCachePath(fullPath string) string {
	if !f.isLink {
		return fullPath
	}
	return fullPath + fs.LinkSuffix
}

// _cachePath returns the full path of the file with the fs.LinkSuffix if appropriate
// use when lock is held
func (f *File) _cachePath() string {
	dPath, leaf := f.dPath, f.leaf
	if f.isLink {
		leaf += fs.LinkSuffix
	}
	return path.Join(dPath, leaf)
}

// CachePath returns the full path of the file with the fs.LinkSuffix if appropriate
//
// We use this path when storing files in the cache.
func (f *File) CachePath() string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f._cachePath()
}

// Inode returns the inode number - satisfies Node interface
func (f *File) Inode() uint64 {
	return f.inode
}

// Node returns the Node associated with this - satisfies Noder interface
func (f *File) Node() Node {
	return f
}

// renameDir - call when a directory above has been renamed. pause may hold the
// upload of the file and ends for it.
func (f *File) renameDir(pause *vfscache.Pause) {
	f.mu.RLock()
	d, dPath, cachePath, gone := f.d, f.dPath, f._cachePath(), f.gone
	f.mu.RUnlock()
	newPath := d.Path() // another rename can have changed it once more, which then follows
	if gone || dPath == newPath {
		return
	}
	committed := false
	commit := func(swap func() error) error {
		committed = true
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.d != d || f.dPath != dPath || f._cachePath() != cachePath {
			return errors.New("file was renamed meanwhile")
		}
		err := swap()
		f.dPath = newPath
		if d.vfs.cache != nil && (d.vfs.cache.DirtyItem(f._cachePath()) != nil || err != nil && d.vfs.cache.DirtyItem(cachePath) != nil) {
			f.o = nil // it has the old name, and the listing leaves changed files alone
		}
		return err
	}
	var err error
	if d.vfs.cache != nil {
		err = d.vfs.cache.DirRenameFile(cachePath, path.Join(newPath, path.Base(cachePath)), pause, commit)
	} else {
		err = commit(func() error { return nil })
	}
	if err != nil {
		if !committed {
			_ = commit(func() error { return err })
		}
		fs.Errorf(cachePath, "Dir.Rename to %q failed in Cache: %v", newPath, err) // DirRename tries again
	}
}

// applyPendingRename runs a previously set rename operation if there are no
// more remaining writers. Call without lock held, also without muRW.
func (f *File) applyPendingRename() {
	f.mu.RLock()
	fun := f.pendingRenameFun
	writing := f._writingInProgress()
	f.mu.RUnlock()
	if fun == nil || writing {
		return
	}
	fs.Debugf(f.Path(), "Running delayed rename now")
	defer f.VFS().beginRename(func() []string { return []string{f.CachePath()} })()
	if err := fun(f.ctx); err != nil {
		fs.Errorf(f.Path(), "delayed File.Rename error: %v", err)
	}
}

// rename attempts to immediately rename a file if there are no open writers.
// Otherwise it will queue the rename operation on the remote until no writers
// remain.
//
// Call between beginRename and its end, so that no directory above moves.
func (f *File) rename(ctx context.Context, destDir *Dir, newName string) error {
	f.mu.RLock()
	d := f.d
	oldPendingRenameFun := f.pendingRenameFun
	oldPath := f._cachePath()
	newCacheName := f._fixCachePath(newName)
	gone, oldLeaf := f.gone, f.leaf
	f.mu.RUnlock()
	if gone {
		return ESTALE
	}

	if features := d.Fs().Features(); features.Move == nil && features.Copy == nil {
		err := fmt.Errorf("Fs %q can't rename files (no server-side Move or Copy)", d.Fs())
		fs.Errorf(f.Path(), "Dir.Rename error: %v", err)
		return err
	}

	// File.mu is unlocked here to call Dir.Path()
	newPath := path.Join(destDir.Path(), newCacheName)

	// A pending guarded file captures its new destination before any name changes.
	var capture *vfscache.RenameCapture
	if d.vfs.cache != nil {
		var err error
		if capture, err = d.vfs.cache.CaptureRename(oldPath, newPath); err != nil {
			fs.Errorf(f.Path(), "File.Rename error: %v", err)
			return err
		}
	}

	delayed := false // the file has its new name already
	renameCall := func(ctx context.Context) (err error) {
		if delayed {
			newPath = f.CachePath() // a directory above may have moved since
		}
		// chain rename calls if any
		if oldPendingRenameFun != nil {
			err := oldPendingRenameFun(ctx)
			if err != nil {
				return err
			}
		}

		var pause *vfscache.Pause
		if d.vfs.cache != nil && oldPath != newPath {
			pause = d.vfs.cache.PauseUploads(oldPath, newPath) // the end of one changes f.o
			defer pause.Resume()
		}
		f.mu.RLock()
		o := f.o
		d := f.d
		f.mu.RUnlock()
		var other fs.Object // keeps its name on the remote
		conflict := pause != nil && d.vfs.cache.InConflict(oldPath)
		if conflict {
			o = nil
			if other, err = d.Fs().NewObject(ctx, oldPath); err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
				fs.Errorf(f.Path(), "File.Rename error: %v", err)
				return err
			}
		} else if o == nil && pause != nil {
			if o, err = d.vfs.replacedObject(ctx, oldPath); err != nil {
				fs.Errorf(f.Path(), "File.Rename error: %v", err)
				return err
			}
		}
		var newObject fs.Object
		// if o is nil then are writing the file so no need to rename the object
		if o != nil {
			if o.Remote() == newPath {
				// no need to rename
				if delayed {
					return nil
				}
				return f.commitRename(destDir, newName, nil, func() error { return nil })
			}

			dstOverwritten, _ := d.Fs().NewObject(ctx, newPath)
			if pause != nil {
				if err = pause.RecordMove(oldPath, newPath, o, dstOverwritten != nil); err != nil {
					fs.Errorf(f.Path(), "File.Rename error: %v", err)
					return err
				}
			}

			// do the move of the remote object
			newObject, err = operations.Move(ctx, d.Fs(), dstOverwritten, newPath, o)
			if err != nil {
				fs.Errorf(f.Path(), "File.Rename error: %v", err)
				return err
			}

			// newObject can be nil here for example if --dry-run
			if newObject == nil {
				err = errors.New("rename failed: nil object returned")
				fs.Errorf(f.Path(), "File.Rename %v", err)
				return err
			}
		}
		// Rename in the cache and update the node with the new details
		fs.Debugf(f.Path(), "Updating file with %v %p", newObject, f)
		committed := false
		commit := func(swap func() error) error {
			committed = true
			finish := func() error {
				err := swap()
				if err == nil || newObject != nil {
					f.pendingRenameFun = nil
				}
				if err == nil && conflict {
					f.o = nil
				}
				return err
			}
			if !delayed {
				return f.commitRename(destDir, newName, newObject, finish)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if newObject != nil {
				f.o = newObject
				f._setIsLink()
			}
			return finish()
		}
		if d.vfs.cache == nil {
			return commit(func() error { return nil })
		}
		if err := d.vfs.cache.RenameCaptured(oldPath, newPath, newObject, capture, pause, commit); err != nil {
			fs.Errorf(f.Path(), "File.Rename failed in Cache: %v", err)
			if newObject == nil {
				return err // the file is only in the cache, under its old name
			}
			if !committed {
				_ = commit(func() error { return err })
			}
			// The changes of the file that was replaced must not follow.
			d.vfs.cache.Remove(newPath)
			if d.vfs.cache.DirtyItem(oldPath) != nil {
				return fmt.Errorf("the file on the remote was renamed to %q, but its changes have the old name, so keep both as they are until the upload: %w", newPath, err)
			}
		}
		if other != nil {
			d.addObject(newFile(d, d.Path(), other, oldLeaf))
		}
		return nil
	}

	// Delay the rename if not using RW caching. For the minimal case we
	// need to look in the cache to see if caching is in use.
	CacheMode := d.vfs.Opt.CacheMode
	if f.writingInProgress() &&
		(CacheMode < vfscommon.CacheModeMinimal ||
			(CacheMode == vfscommon.CacheModeMinimal && !destDir.vfs.cache.Exists(oldPath))) {
		fs.Debugf(oldPath, "File is currently open, delaying rename %p", f)
		delayed = true
		return f.commitRename(destDir, newName, nil, func() error {
			f.pendingRenameFun = renameCall
			return nil
		})
	}

	defer destDir.expect(newName)()
	return renameCall(ctx)
}

// replacedObject returns the file on the remote that the changes at cachePath
// will replace, if they are of another file which was moved over it. It would
// stay behind, or come back, when that goes.
func (vfs *VFS) replacedObject(ctx context.Context, cachePath string) (fs.Object, error) {
	if !vfs.cache.ReplacesUnknown(cachePath) {
		return nil, nil
	}
	o, err := vfs.f.NewObject(ctx, cachePath)
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to look up the file that is to be replaced: %w", err)
	}
	return o, nil
}

// _lacksObject reports whether the file was uploaded from the cache, but f has no
// object. Call with the lock held.
func (f *File) _lacksObject() bool {
	if f.o != nil || f.gone {
		return false
	}
	item := f.d.vfs.cache.Item(f._cachePath())
	return item.WrittenBack() && !item.IsDirty() && item.Exists()
}

// findObject looks up the remote file if it was uploaded from the cache but the
// directory entry has no object. Without one the cache would take it for a file
// that was deleted on the remote.
func (f *File) findObject() error {
	for {
		// With the lock held the path does not change, so no other file has the item
		f.mu.RLock()
		remote, name, find := f.d.vfs.f, f._cachePath(), f._lacksObject()
		f.mu.RUnlock()
		if !find {
			return nil
		}
		o, err := remote.NewObject(f.ctx, name)
		if f.CachePath() != name || f.getObject() != nil {
			continue // it was renamed or uploaded meanwhile
		}
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return ENOENT
		} else if err != nil {
			return fmt.Errorf("failed to look up the uploaded file: %w", err)
		}
		f.setObject(o)
		return nil
	}
}

// commitRename runs swap, which renames f in the cache, with mu held and makes f
// the entry newName of destDir in the same step. So at any time each file has
// the cache item of its path, and the name leads to the old file or to the new
// one.
//
// If the file has moved on the remote, to newObject, its name changes also if swap
// fails, unless it has changes that are not uploaded. Then f stays with those, and
// newName gets a file of its own.
func (f *File) commitRename(destDir *Dir, newName string, newObject fs.Object, swap func() error) error {
	f.mu.RLock()
	d, leaf := f.d, f.leaf
	f.mu.RUnlock()
	failed := false
	if d != destDir {
		d.delNode(leaf, f)
		defer func() { // with the locks below released
			if failed {
				d.addObject(f)
			}
		}()
	}
	destDir.mu.Lock()
	defer destDir.mu.Unlock()
	replaced, _ := destDir.items[newName].(*File)
	if replaced == nil {
		replaced = destDir.dropped[newName].Value()
	}
	if replaced == f {
		replaced = nil
	}
	if replaced != nil {
		replaced.mu.Lock()
		defer replaced.mu.Unlock()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gone {
		return ESTALE
	}
	stay := func() {}
	if replaced != nil {
		stay = replaced._leave()
	}
	err := swap()
	if err != nil && newObject == nil {
		stay()
		failed = true
		return err
	}
	if err != nil && d.vfs.cache.DirtyItem(f._cachePath()) != nil {
		failed = true
		f.o = nil
		if d == destDir {
			d._addNode(leaf, f, true) // the remote does not list it
		}
		destDir._addNode(newName, newFile(destDir, destDir.path, newObject, newName), true)
		return err
	}
	if d == destDir {
		d._delNode(leaf, f)
	}
	f.d, f.dPath, f.leaf = destDir, destDir.path, newName
	if newObject != nil {
		f.o = newObject
		f._setIsLink()
	}
	destDir._addNode(newName, f, true)
	return err
}

// _leave notes that another file takes the name of f or that f is removed. From
// then on f is what open handles have, and opening it again fails. stay undoes
// it.
//
// Call both with lock held.
func (f *File) _leave() (stay func()) {
	pendingModTime := f.pendingModTime
	f.size.Store(f._size())
	if f.d.vfs.Opt.CacheMode >= vfscommon.CacheModeMinimal {
		if item := f.d.vfs.cache.DirtyItem(f._cachePath()); item != nil {
			if modTime, err := item.GetModTime(); err == nil {
				f.pendingModTime = modTime
			}
		}
	}
	f.gone = true
	return func() { f.gone, f.pendingModTime = false, pendingModTime }
}

// addWriter adds a write handle to the file
func (f *File) addWriter(h Handle) {
	f.mu.Lock()
	if !f._writingInProgress() {
		f.size.Store(f._size()) // f shows it until h is used, and it may be from another version
	}
	f.writers = append(f.writers, h)
	f.nwriters.Add(1)
	f.mu.Unlock()
}

// delWriter removes a write handle from the file. The caller has to call
// applyPendingRename after that.
func (f *File) delWriter(h Handle) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var found = -1
	for i := range f.writers {
		if f.writers[i] == h {
			found = i
			break
		}
	}
	if found >= 0 {
		f.writers = slices.Delete(f.writers, found, found+1)
		f.nwriters.Add(-1)
	} else {
		fs.Debugf(f._path(), "File.delWriter couldn't find handle")
	}
}

// activeWriters returns the number of writers on the file
//
// Note that we don't take the mutex here.  If we do then we can get a
// deadlock.
func (f *File) activeWriters() int {
	return int(f.nwriters.Load())
}

// roundModTime rounds the time passed in to the Precision of the
// underlying Fs
func (d *Dir) roundModTime(modTime time.Time) time.Time {
	precision := d.f.Precision()
	if precision == fs.ModTimeNotSupported {
		return modTime
	}
	return modTime.Truncate(precision)
}

// ModTime returns the modified time of the file
//
// if NoModTime is set then it returns the mod time of the directory on the
// remote
func (f *File) ModTime() (modTime time.Time) {
	f.mu.RLock()
	d, o, pendingModTime, virtualModTime := f.d, f.o, f.pendingModTime, f.virtualModTime
	var dirty *vfscache.Item
	if d.vfs.Opt.CacheMode >= vfscommon.CacheModeMinimal && !f.gone {
		dirty = d.vfs.cache.DirtyItem(f._cachePath())
	}
	f.mu.RUnlock()

	// Set the virtual modtime up for backends which don't support setting modtime
	//
	// Note that we only cache modtime values that we have returned to the OS
	// if we haven't returned a value to the OS then we can change it
	defer func() {
		if d.f.Precision() == fs.ModTimeNotSupported && (virtualModTime == nil || !virtualModTime.Equal(modTime)) {
			f.virtualModTime = &modTime
			fs.Debugf(f.Path(), "Set virtual modtime to %v", f.virtualModTime)
		}
	}()

	if d.vfs.Opt.NoModTime {
		return d.fileModTime()
	}
	// Read the modtime from a dirty item if it exists
	if dirty != nil {
		modTime, err := dirty.GetModTime()
		if err != nil {
			fs.Errorf(f.Path(), "ModTime: Item GetModTime failed: %v", err)
		} else {
			return d.roundModTime(modTime)
		}
	}
	if !pendingModTime.IsZero() {
		return d.roundModTime(pendingModTime)
	}
	if virtualModTime != nil && !virtualModTime.IsZero() {
		fs.Debugf(f.Path(), "Returning virtual modtime %v", f.virtualModTime)
		return d.roundModTime(*virtualModTime)
	}
	if o == nil {
		return time.Now()
	}
	return o.ModTime(f.ctx)
}

// nonNegative returns 0 if i is -ve, i otherwise
func nonNegative(i int64) int64 {
	if i >= 0 {
		return i
	}
	return 0
}

// Size of the file
func (f *File) Size() int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f._size()
}

// _size returns the size of the file
// use when lock is held
func (f *File) _size() int64 {
	if f.gone {
		return f.size.Load()
	}

	// Read the size from a dirty item if it exists
	if f.d.vfs.Opt.CacheMode >= vfscommon.CacheModeMinimal {
		if item := f.d.vfs.cache.DirtyItem(f._cachePath()); item != nil {
			size, err := item.GetSize()
			if err != nil {
				fs.Errorf(f._path(), "Size: Item GetSize failed: %v", err)
			} else {
				return size
			}
		}
	}

	// if o is nil it isn't valid yet or there are writers, so return the size so far
	if f._writingInProgress() {
		return f.size.Load()
	}
	return nonNegative(f.o.Size())
}

// refresh gives f its object after a rename of a directory above it. That has
// the old name until the directory is read again, and a mount that still knows f
// doesn't ask for its name again. Without it another file can have the old name.
func (f *File) refresh() error {
	f.mu.RLock()
	d, leaf := f.d, f.leaf
	old := !f.gone && f.o != nil && f.o.Remote() != f._cachePath()
	f.mu.RUnlock()
	if !old {
		return nil
	}
	node, err := d.stat(leaf)
	if err != nil {
		return err
	}
	now, ok := node.(*File)
	if !ok || now == f {
		return nil
	}
	now.mu.RLock()
	o, dPath := now.o, now.dPath
	now.mu.RUnlock()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.d == d && f.leaf == leaf && !f.gone {
		f.o, f.dPath = o, dPath
	}
	return nil
}

// SetModTime sets the modtime for the file
//
// if NoModTime is set then it does nothing
func (f *File) SetModTime(modTime time.Time) error {
	if opt := &f.VFS().Opt; opt.NoModTime {
		return nil
	} else if opt.ReadOnly {
		return EROFS
	}
	defer f.VFS().keepPath(f.Path)()
	if err := f.refresh(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	f.pendingModTime = modTime
	if f.gone {
		return nil
	}

	// set the time of the file in the cache
	if f.d.vfs.cache != nil && f.d.vfs.cache.Exists(f._cachePath()) {
		f.d.vfs.cache.SetModTime(f._cachePath(), f.pendingModTime, f.o)
	}

	// Only update the ModTime when there are no writers, setObject will do it
	if !f._writingInProgress() {
		if f.d.vfs.cache != nil && f.d.vfs.cache.DirtyItem(f._cachePath()) != nil {
			f.pendingModTime = time.Time{} // the upload takes it along, and f.o may be replaced already
			return nil
		}
		return f._applyPendingModTime()
	}

	// queue up for later, hoping f.o becomes available
	return nil
}

// Apply a pending mod time
//
// Call with the mutex held. It is released during the request, as a listing of
// the directory needs it. The time stays pending until the request has ended.
func (f *File) _applyPendingModTime() error {
	if f.pendingModTime.IsZero() || f.gone {
		return nil
	}
	f.mu.Unlock()
	f.applyMu.Lock()
	defer f.applyMu.Unlock()
	f.mu.Lock()
	for {
		if f.pendingModTime.IsZero() || f.gone {
			return nil
		}
		o, modTime, d, leaf := f.o, f.pendingModTime, f.d, f.leaf
		if o == nil {
			f.pendingModTime = time.Time{}
			return errors.New("cannot apply ModTime, file object is not available")
		}

		dt := modTime.Sub(o.ModTime(f.ctx))
		modifyWindow := o.Fs().Precision()
		if dt < modifyWindow && dt > -modifyWindow {
			fs.Debugf(o, "Not setting pending mod time %v as it is already set", modTime)
			f.pendingModTime = time.Time{}
			return nil
		}

		// set the time of the object
		f.mu.Unlock()
		d.mu.Lock()
		d._newTime(leaf) // or a listing from before takes o, which has its new time soon, for another version
		d.mu.Unlock()
		err := o.SetModTime(f.ctx, modTime)
		// A listing from before the request must not come between this and f.mu.
		d.mu.Lock()
		if err == nil {
			d._newTime(leaf)
		}
		f.mu.Lock()
		d.mu.Unlock()
		if f.gone {
			return nil
		}
		if err == nil && (f.o != o || !f.pendingModTime.Equal(modTime)) {
			continue // replaced or set again meanwhile
		}
		if f.pendingModTime.Equal(modTime) {
			f.pendingModTime = time.Time{}
		}
		switch err {
		case nil:
			fs.Debugf(o, "Applied pending mod time %v OK", modTime)
			// The cache fingerprint predates the new modtime, so refresh
			// it or the next open discards the cached data as stale.
			if f.d.vfs.cache != nil && f.d.vfs.cache.Exists(f._cachePath()) {
				f.d.vfs.cache.SetModTime(f._cachePath(), modTime, o)
			}
		case fs.ErrorCantSetModTime, fs.ErrorCantSetModTimeWithoutDelete:
			// do nothing, in order to not break "touch somefile" if it exists already
		default:
			fs.Errorf(o, "Failed to apply pending mod time %v: %v", modTime, err)
			return err
		}
		return nil
	}
}

// applyPendingModTime applies a pending mod time after a handle was closed. If it had
// opened the file, an upload may take the time along. Call without lock held, also
// without muRW.
func (f *File) applyPendingModTime(opened bool) error {
	f.mu.RLock()
	pending := !f.pendingModTime.IsZero() && !f.gone
	f.mu.RUnlock()
	if !pending {
		return nil
	}
	defer f.VFS().keepPath(f.Path)()
	if err := f.refresh(); err != nil {
		return err
	}
	if opened && (f.getObject() == nil || f.VFS().cache.DirtyItem(f.CachePath()) != nil) {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f._applyPendingModTime()
}

// _writingInProgress returns true of there are any open writers
// Call with read lock held
func (f *File) _writingInProgress() bool {
	return f.o == nil || len(f.writers) != 0
}

// writingInProgress returns true of there are any open writers
func (f *File) writingInProgress() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.o == nil || len(f.writers) != 0
}

// Update the size while writing
func (f *File) setSize(n int64) {
	f.size.Store(n)
}

// Update the object when written and add it to the directory
func (f *File) setObject(o fs.Object) {
	f.mu.RLock()
	d := f.d
	f.mu.RUnlock()

	// First, as an older listing can bring back the replaced object until then.
	// File.mu must not be held.
	d.addNode(f, true)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.o = o
	f._setIsLink()
	if cache := f.d.vfs.cache; cache != nil && cache.DirtyItem(f._cachePath()) != nil {
		f.pendingModTime = time.Time{} // the upload had the time of the cache, which can be that of a later write
	}
	_ = f._applyPendingModTime()
}

// Update the object but don't update the directory cache - for use by
// the directory cache
//
// It returns false if o is another version of the file while this one is open
// for reading. Then o needs a File of its own, as the kernel keeps the pages of
// both together otherwise, and f is left to its handles.
func (f *File) setObjectNoUpdate(o fs.Object) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f._onlyRead() && !vfscache.SameVersion(f.ctx, f.o, o) {
		f._leave()
		if cache := f.d.vfs.cache; cache != nil {
			cache.Leave(f._cachePath())
		}
		return false
	}
	f.o = o
	f._setIsLink()
	f.virtualModTime = nil
	fs.Debugf(f._path(), "Reset virtual modtime")
	return true
}

// inDir reports whether f, which was forgotten, still is the file with its name
// in d.
func (f *File) inDir(d *Dir) bool {
	if f.removing.Load() { // it has mu during its request, and the listing must not wait for that
		return false
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	return !f.gone && f.d == d
}

// _onlyRead reports whether f is open, but has no changes and no handle which
// can make some. Call with the lock held.
func (f *File) _onlyRead() bool {
	if f.o == nil || f.gone || f.nwriters.Load() != 0 {
		return false
	}
	cache := f.d.vfs.cache
	if cache != nil && cache.DirtyItem(f._cachePath()) != nil {
		return false
	}
	return f.nreaders.Load() != 0 || cache != nil && cache.HasHandle(f._cachePath())
}

// Get the current fs.Object - may be nil
func (f *File) getObject() fs.Object {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.o
}

// exists returns whether the file exists already
func (f *File) exists() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.o != nil
}

// Wait for f.o to become non nil for a short time returning it or an
// error.  Use when opening a read handle.
//
// Call without the mutex held
func (f *File) waitForValidObject() (o fs.Object, err error) {
	for range 50 {
		f.mu.RLock()
		o = f.o
		nwriters := len(f.writers)
		f.mu.RUnlock()
		if o != nil {
			return o, nil
		}
		if nwriters == 0 {
			return nil, errors.New("can't open file - writer failed")
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, ENOENT
}

// openRead open the file for read
func (f *File) openRead() (fh *ReadFileHandle, err error) {
	f.nreaders.Add(1) // before it gets the object, see _onlyRead
	defer func() {
		if err != nil {
			f.nreaders.Add(-1)
		}
	}()
	// if o is nil it isn't valid yet
	o, err := f.waitForValidObject()
	if err != nil {
		return nil, err
	}
	// fs.Debugf(f.Path(), "File.openRead")

	fh, err = newReadFileHandle(f, o)
	if err != nil {
		fs.Debugf(f.Path(), "File.openRead failed: %v", err)
		return nil, err
	}
	return fh, nil
}

// openWrite open the file for write
func (f *File) openWrite(flags int) (fh *WriteFileHandle, err error) {
	f.mu.RLock()
	d := f.d
	f.mu.RUnlock()

	if d.vfs.Opt.ReadOnly {
		return nil, EROFS
	}
	// fs.Debugf(f.Path(), "File.openWrite")

	fh, err = newWriteFileHandle(d, f, f.Path(), flags)
	if err != nil {
		fs.Debugf(f.Path(), "File.openWrite failed: %v", err)
		return nil, err
	}
	return fh, nil
}

// openRW open the file for read and write using a temporary file
//
// It uses the open flags passed in.
func (f *File) openRW(flags int) (fh *RWFileHandle, err error) {
	f.mu.RLock()
	d := f.d
	f.mu.RUnlock()

	// FIXME chunked
	if flags&accessModeMask != os.O_RDONLY && d.vfs.Opt.ReadOnly {
		return nil, EROFS
	}
	// fs.Debugf(f.Path(), "File.openRW")

	fh, err = newRWFileHandle(d, f, flags)
	if err != nil {
		fs.Debugf(f.Path(), "File.openRW failed: %v", err)
		return nil, err
	}
	return fh, nil
}

// dirtyItem returns the item in the cache if it has changes that are not
// uploaded, and otherwise nil.
func (f *File) dirtyItem() *vfscache.Item {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.d.vfs.cache == nil || f.gone {
		return nil
	}
	return f.d.vfs.cache.DirtyItem(f._cachePath())
}

// Sync writes the changes in the cache to the disk, whichever handle made them
// and also after it was closed. Without a cache it does nothing.
func (f *File) Sync() error {
	item := f.dirtyItem()
	if item == nil {
		return nil
	}
	err := item.Sync()
	if err != nil && !item.IsDirty() {
		return nil // it was uploaded meanwhile
	}
	return err
}

// Remove the file
func (f *File) Remove() (err error) {
	defer log.Trace(f.Path(), "")("err=%v", &err)
	f.mu.RLock()
	d := f.d
	f.mu.RUnlock()

	if d.vfs.Opt.ReadOnly {
		return EROFS
	}

	defer d.vfs.keepPath(f.Path)()
	return f.remove()
}

// remove is Remove. Call while its path is kept.
func (f *File) remove() (err error) {
	f.mu.RLock()
	d := f.d
	f.mu.RUnlock()

	if err := f.refresh(); err != nil {
		return err
	}

	// A held generation, or the protected local ancestry above it, may not be
	// removed by a mount caller. Copy-out and read stay available.
	if d.vfs.cache != nil {
		if reason := d.vfs.cache.GuardHeldItem(f.CachePath()); reason != "" {
			fs.Errorf(f._path(), "File.Remove refused held generation: %s", reason)
			return EPERM
		}
	}

	// Remove the object from the remote and the cache
	f.removing.Store(true)
	defer f.removing.Store(false)
	for {
		var pause *vfscache.Pause
		if d.vfs.cache != nil {
			pause = d.vfs.cache.PauseUploads(f.CachePath()) // the end of a running upload needs mu
		}
		f.muRW.Lock() // muRW must be locked before mu to avoid
		f.mu.Lock()   // deadlock in RWFileHandle.openPending and .close
		if pause == nil {
			break
		}
		if f.gone || pause.Covers(f._cachePath()) {
			defer pause.Resume()
			break
		}
		f.mu.Unlock() // it was renamed or changed meanwhile, and its upload may run
		f.muRW.Unlock()
		pause.Resume()
	}
	if f.gone { // and another file may have its name
		f.mu.Unlock()
		f.muRW.Unlock()
		return nil
	}
	stay := f._leave()
	o := f.o
	if o == nil && d.vfs.cache != nil {
		o, err = d.vfs.replacedObject(f.ctx, f._cachePath())
	}
	removed := d.vfs.namespace.removes(f.d, f._path(), o)
	// The changes are the only copy, so they go last.
	if o != nil {
		err = o.Remove(f.ctx)
	}
	if errors.Is(err, fs.ErrorObjectNotFound) && d.vfs.cache != nil && d.vfs.cache.DirtyItem(f._cachePath()) != nil {
		err = nil
	}
	if err != nil {
		fs.Debugf(f._path(), "File.Remove file error: %v", err)
		stay()
	} else if d.vfs.cache != nil {
		d.vfs.cache.Remove(f._cachePath())
	}
	d = f.d
	leaf := f.leaf
	f.mu.Unlock()
	f.muRW.Unlock()

	// Remove the item from the directory listing
	// called with File.mu released when there is no error removing the underlying file
	if err == nil {
		removed(d.delNode(leaf, f))
	} else {
		removed(false)
	}
	return err
}

// RemoveAll the file - same as remove for files
func (f *File) RemoveAll() error {
	return f.Remove()
}

// DirEntry returns the underlying fs.DirEntry - may be nil
func (f *File) DirEntry() (entry fs.DirEntry) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.o
}

// Dir returns the directory this file is in
func (f *File) Dir() *Dir {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.d
}

// VFS returns the instance of the VFS
func (f *File) VFS() *VFS {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.d.vfs
}

// Fs returns the underlying Fs for the file
func (f *File) Fs() fs.Fs {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.d.Fs()
}

// MaxSymlinkIterations is the largest number of symlink evaluations EvalSymlinks will do.
const MaxSymlinkIterations = 32

// If f is a symlink then it resolves it to a new Node.
//
// This is a simplistic symlink resolver - it only resolves direct
// symlinks, it will **not** resolve paths that point into a directory
// via a symlink.
//
// It returns the target node after the evaluation of all symbolic
// links.
//
// It returns an error if too many symlinks need to be resolved
// (ELOOP) or there is a loop.
func (f *File) resolveNode() (target Node, err error) {
	defer log.Trace(f.Path(), "")("target=%v, err=%v", &target, &err)
	seen := make(map[string]struct{})
	for range MaxSymlinkIterations {
		// If f isn't a symlink, we've arrived at the target
		if !f.IsSymlink() {
			return f, nil
		}

		// Read the symlink
		fd, err := f.Open(os.O_RDONLY | o_SYMLINK)
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(fd)
		closeErr := fd.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		targetPath := string(b)

		// Convert to a path relative to the root
		// Symlinks are relative to their file node
		if !path.IsAbs(targetPath) {
			basePath := path.Dir(f.Path())
			targetPath = path.Join(basePath, targetPath)
		}

		// Clean the path, rclone style
		targetPath = path.Clean(targetPath)
		if targetPath == "." {
			targetPath = ""
		}

		// Check if we've already seen this path
		if _, ok := seen[targetPath]; ok {
			return nil, ELOOP
		}
		seen[targetPath] = struct{}{}

		// Resolve the targetPath into a node
		target, err = f.d.vfs.Stat(targetPath)
		if err != nil {
			return nil, err
		}

		// Return node as it must be the destination if not a file
		var ok bool
		f, ok = target.(*File)
		if !ok {
			return target, nil
		}
	}
	return nil, ELOOP
}

// Open also implements the internal flag o_SYMLINK which instead
// of opening the file a symlink points to, opens the symlink itself.
// This is used for reading and writing the symlink and shouldn't be
// used externally.
const o_SYMLINK = 0x4000_0000 //nolint:revive

// Open a file according to the flags provided
//
//	O_RDONLY open the file read-only.
//	O_WRONLY open the file write-only.
//	O_RDWR   open the file read-write.
//
//	O_APPEND append data to the file when writing.
//	O_CREATE create a new file if none exists.
//	O_EXCL   used with O_CREATE, file must not exist
//	O_SYNC   open for synchronous I/O.
//	O_TRUNC  if possible, truncate file when opened
//
// We ignore O_SYNC and O_EXCL
func (f *File) Open(flags int) (fd Handle, err error) {
	defer log.Trace(f.Path(), "flags=%s", decodeOpenFlags(flags))("fd=%v, err=%v", &fd, &err)
	_ = f.refresh()
	var (
		write    bool // if set need write support
		read     bool // if set need read support
		rdwrMode = flags & accessModeMask
	)

	// If this is a symlink, then resolve it
	if f.IsSymlink() && flags&o_SYMLINK == 0 {
		target, err := f.resolveNode()
		if err != nil {
			return nil, err
		}
		return target.Open(flags)
	}
	flags &^= o_SYMLINK

	// http://pubs.opengroup.org/onlinepubs/7908799/xsh/open.html
	// The result of using O_TRUNC with O_RDONLY is undefined.
	// Linux seems to truncate the file, but we prefer to return EINVAL
	if rdwrMode == os.O_RDONLY && flags&os.O_TRUNC != 0 {
		return nil, EINVAL
	}

	// Figure out the read/write intents
	switch {
	case rdwrMode == os.O_RDONLY:
		read = true
	case rdwrMode == os.O_WRONLY:
		write = true
	case rdwrMode == os.O_RDWR:
		read = true
		write = true
	default:
		fs.Debugf(f.Path(), "Can't figure out how to open with flags: 0x%X", flags)
		return nil, EPERM
	}

	// If append is set then set read to force openRW
	if flags&os.O_APPEND != 0 {
		read = true
		f.mu.Lock()
		f.appendMode = true
		f.mu.Unlock()
	}

	// If truncate is set then set write to force openRW
	if flags&os.O_TRUNC != 0 {
		write = true
	}

	// If create is set then set write to force openRW
	if flags&os.O_CREATE != 0 {
		write = true
	}

	// Open the correct sort of handle
	f.mu.RLock()
	d, gone := f.d, f.gone
	f.mu.RUnlock()
	CacheMode := d.vfs.Opt.CacheMode
	if gone {
		err = ESTALE
	} else if CacheMode >= vfscommon.CacheModeMinimal && (d.vfs.cache.InUse(f.CachePath()) || d.vfs.cache.Exists(f.CachePath())) {
		fd, err = f.openRW(flags)
	} else if read && write {
		if CacheMode >= vfscommon.CacheModeMinimal {
			fd, err = f.openRW(flags)
		} else {
			// Open write only and hope the user doesn't
			// want to read.  If they do they will get an
			// EPERM plus an Error log.
			fd, err = f.openWrite(flags)
		}
	} else if write {
		if CacheMode >= vfscommon.CacheModeWrites {
			fd, err = f.openRW(flags)
		} else {
			fd, err = f.openWrite(flags)
		}
	} else if read {
		if CacheMode >= vfscommon.CacheModeFull {
			fd, err = f.openRW(flags)
		} else {
			fd, err = f.openRead()
		}
	} else {
		fs.Debugf(f.Path(), "Can't figure out how to open with flags: 0x%X", flags)
		return nil, EPERM
	}
	if err == ESTALE {
		// The caller looks the name up again, so it must not find f.
		d.dropNode(f)
	}
	// if creating a file, add the file to the directory
	if err == nil && flags&os.O_CREATE != 0 {
		// called without File.mu held
		d.addObject(f)
	}
	return fd, err
}

// Truncate changes the size of the named file.
func (f *File) Truncate(size int64) (err error) {
	// make a copy of fh.writers with the lock held then unlock so
	// we can call other file methods.
	f.mu.Lock()
	writers := make([]Handle, len(f.writers))
	copy(writers, f.writers)
	f.mu.Unlock()

	// If have writers then call truncate for each writer
	if len(writers) != 0 {
		var openWriters = len(writers)
		fs.Debugf(f.Path(), "Truncating %d file handles", len(writers))
		for _, h := range writers {
			truncateErr := h.Truncate(size)
			if truncateErr == ECLOSED {
				// Ignore ECLOSED since file handle can get closed while this is running
				openWriters--
			} else if truncateErr != nil {
				err = truncateErr
			}
		}
		// If at least one open writer return here
		if openWriters > 0 {
			return err
		}
	}

	var oldSize int64
	if item := f.dirtyItem(); item != nil {
		// there may be no object before its upload
		if oldSize, err = item.GetSize(); err != nil {
			return err
		}
	} else {
		// if o is nil it isn't valid yet
		o, err := f.waitForValidObject()
		if err != nil {
			return err
		}
		oldSize = o.Size()
	}

	// If no writers, and size is already correct then all done
	if oldSize == size {
		return nil
	}

	fs.Debugf(f.Path(), "Truncating file")

	// Otherwise if no writers then truncate the file by opening
	// the file and truncating it.
	flags := os.O_WRONLY
	if size == 0 {
		flags |= os.O_TRUNC
	}
	fh, err := f.Open(flags)
	if err != nil {
		return err
	}
	defer fs.CheckClose(fh, &err)
	if size != 0 {
		return fh.Truncate(size)
	}
	return nil
}
