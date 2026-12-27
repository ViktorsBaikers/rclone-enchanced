package vfs

import (
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/log"
	"github.com/rclone/rclone/vfs/vfscache"
)

// RWFileHandle is a handle that can be open for read and write.
//
// It will be open to a temporary file which, when closed, will be
// transferred to the remote.
type RWFileHandle struct {
	// read only variables
	file  *File
	d     *Dir
	flags int            // open flags
	item  *vfscache.Item // cached file item

	// read write variables protected by mutex
	mu          sync.Mutex
	offset      int64 // file pointer offset
	closed      bool  // set if handle has been closed
	opened      bool
	writeCalled bool // if any Write() methods have been called
	changed     bool // if the file was written or cut through it
}

// Lock performs Unix locking, not supported
func (fh *RWFileHandle) Lock() error {
	return os.ErrInvalid
}

// Unlock performs Unix unlocking, not supported
func (fh *RWFileHandle) Unlock() error {
	return os.ErrInvalid
}

func newRWFileHandle(d *Dir, f *File, flags int) (fh *RWFileHandle, err error) {
	defer log.Trace(f.Path(), "")("err=%v", &err)
	if flags&accessModeMask != os.O_RDONLY {
		f.nwriters.Add(1) // until it has the writer, see _onlyRead
		defer f.nwriters.Add(-1)
	}
	if err := f.findObject(); err != nil && (err != ENOENT || flags&os.O_CREATE == 0) {
		return nil, err
	}
	item, exists, err := f.handleItem(flags)
	if err != nil {
		return nil, err
	}
	opening := &RWFileHandle{
		file:  f,
		d:     d,
		flags: flags,
		item:  item,
	}
	fh = opening
	defer func() {
		if err != nil { // fh is nil then
			opening.abandon(!exists)
		}
	}()

	// truncate immediately if O_TRUNC is set or O_CREATE is set and file doesn't exist
	if !fh.readOnly() && (fh.flags&os.O_TRUNC != 0 || (fh.flags&os.O_CREATE != 0 && !exists)) {
		err = fh.Truncate(0)
		if err != nil {
			err = fmt.Errorf("cache open with O_TRUNC: failed to truncate: %w", err)
			return nil, err
		}
		// we definitely need to write back the item even if we don't write to it
		if err = fh.item.Dirty(); err != nil {
			return nil, fmt.Errorf("cache open failed to create file: %w", err)
		}
	}

	if !fh.readOnly() {
		fh.file.addWriter(fh)
	}

	return fh, nil
}

// abandon undoes what an open which failed has done so far, and the creation of
// the file.
func (fh *RWFileHandle) abandon(created bool) {
	cache := fh.d.vfs.cache
	if created && cache.RemoveCreated(fh.item) {
		fh.d.dropNode(fh.file)
	}
	if fh.opened {
		if err := fh.item.Close(fh.file.setObject); err != nil {
			fs.Errorf(fh.logPrefix(), "RWFileHandle: failed to close after a failed open: %v", err)
		}
	}
	cache.ReleaseHandle(fh.item)
}

// handleItem gets the cache item for a new handle of f. It also returns whether
// the file exists.
func (f *File) handleItem(flags int) (item *vfscache.Item, exists bool, err error) {
	// With the lock held the path does not change before the handle has its item
	f.mu.RLock()
	defer f.mu.RUnlock()
	unlocked := func(fn func()) {
		f.mu.RUnlock()
		defer f.mu.RLock()
		fn()
	}
	cache, deleted := f.d.vfs.cache, false
	var name string
	for {
		if arrived := cache.Arriving(f._cachePath()); arrived != nil {
			unlocked(func() { <-arrived })
			continue
		}
		if f.gone {
			return nil, false, ESTALE
		}
		name = f._cachePath()
		item = cache.Item(name)
		exists = f.o != nil || item.Exists() && (item.IsDirty() || !item.WrittenBack())
		if exists || deleted || !f._lacksObject() {
			break
		}
		// Its upload has just ended, or it would be taken for a new file.
		unlocked(func() { err = f.findObject() })
		if deleted = err == ENOENT; err != nil && !deleted {
			return nil, false, err
		}
	}

	// if O_CREATE and O_EXCL are set and if path already exists, then return EEXIST
	if flags&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL && exists {
		return nil, true, EEXIST
	}
	return cache.HandleItem(name, f, flags&os.O_CREATE != 0 && !exists), exists, nil
}

// readOnly returns whether flags say fh is read only
func (fh *RWFileHandle) readOnly() bool {
	return (fh.flags & accessModeMask) == os.O_RDONLY
}

// writeOnly returns whether flags say fh is write only
func (fh *RWFileHandle) writeOnly() bool {
	return (fh.flags & accessModeMask) == os.O_WRONLY
}

// openPending opens the file if there is a pending open
//
// call with the lock held
func (fh *RWFileHandle) openPending() (err error) {
	if fh.opened {
		return nil
	}
	defer log.Trace(fh.logPrefix(), "")("err=%v", &err)

	_ = fh.file.refresh() // by its old name the object looks like another version or can't be read
	if err := fh.file.findObject(); err != nil && (err != ENOENT || fh.flags&os.O_CREATE == 0) {
		return err
	}

	fh.file.muRW.Lock()
	defer fh.file.muRW.Unlock()

	fh.item, err = fh.d.vfs.cache.OpenHandle(fh.item, func() (fs.Object, error) {
		// Once more, as an upload can have ended since
		if err := fh.file.findObject(); err != nil && (err != ENOENT || fh.flags&os.O_CREATE == 0) {
			return nil, err
		}
		return fh.file.getObject(), nil
	}, func() (*vfscache.Item, error) {
		item, _, err := fh.file.handleItem(0)
		return item, err
	})
	if err != nil {
		return fmt.Errorf("open RW handle failed to open cache file: %w", err)
	}

	size := fh._size() // update size in file and read size
	if fh.flags&os.O_APPEND != 0 {
		fh.offset = size
		fs.Debugf(fh.logPrefix(), "open at offset %d", fh.offset)
	} else {
		fh.offset = 0
	}
	fh.opened = true
	if !fh.readOnly() && !fh.item.Unlinked() { // the first read can be late, when another file has the name
		fh.file.Dir().addObject(fh.file) // make sure the directory has this object in it now
	}
	return nil
}

// String converts it to printable
func (fh *RWFileHandle) String() string {
	if fh == nil {
		return "<nil *RWFileHandle>"
	}
	if fh.file == nil {
		return "<nil *RWFileHandle.file>"
	}
	return fh.file.String() + " (rw)"
}

// Node returns the Node associated with this - satisfies Noder interface
func (fh *RWFileHandle) Node() Node {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.file
}

// updateSize updates the size of the file if necessary
//
// Must be called with fh.mu held
func (fh *RWFileHandle) updateSize() {
	// If read only or not opened then ignore
	if fh.readOnly() || !fh.opened {
		return
	}
	size := fh._size()
	fh.file.setSize(size)
}

// close the file handle returning EBADF if it has been
// closed already.
//
// Must be called with fh.mu held.
//
// Note that we leave the file around in the cache on error conditions
// to give the user a chance to recover it.
func (fh *RWFileHandle) close() (err error) {
	defer log.Trace(fh.logPrefix(), "")("err=%v", &err)
	if !fh.readOnly() {
		defer fh.file.applyPendingRename() // after muRW is unlocked
	}
	if fh.closed {
		return ECLOSED
	}
	defer func(opened bool) { _ = fh.file.applyPendingModTime(opened) }(fh.opened) // before that
	fh.file.muRW.Lock()
	defer fh.file.muRW.Unlock()

	fh.closed = true
	fh.updateSize()
	if fh.opened {
		err = fh.item.Close(fh.file.setObject)
		fh.opened = false
	}
	fh.d.vfs.cache.ReleaseHandle(fh.item)

	if !fh.readOnly() {
		fh.file.delWriter(fh)
	}

	return err
}

// Close closes the file
func (fh *RWFileHandle) Close() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.close()
}

// Flush is called each time the file or directory is closed.
// Because there can be multiple file descriptors referring to a
// single opened file, Flush can be called multiple times.
func (fh *RWFileHandle) Flush() error {
	fh.mu.Lock()
	fs.Debugf(fh.logPrefix(), "RWFileHandle.Flush")
	fh.updateSize()
	item, changed := fh.item, fh.changed
	fh.mu.Unlock()
	if changed { // the close of another handle says nothing about what a program is writing
		item.Flush()
	}
	return nil
}

// Release is called when we are finished with the file handle
//
// It isn't called directly from userspace so the error is ignored by
// the kernel
func (fh *RWFileHandle) Release() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	fs.Debugf(fh.logPrefix(), "RWFileHandle.Release")
	if fh.closed {
		// Don't return an error if called twice
		return nil
	}
	err := fh.close()
	if err != nil {
		fs.Errorf(fh.logPrefix(), "RWFileHandle.Release error: %v", err)
	}
	return err
}

// _size returns the size of the underlying file and also sets it in
// the owning file
//
// call with the lock held
func (fh *RWFileHandle) _size() int64 {
	size, err := fh.item.GetSize()
	if err != nil {
		o := fh.file.getObject()
		if o != nil {
			size = o.Size()
		} else {
			fs.Errorf(fh.logPrefix(), "Couldn't read size of file")
			size = 0
		}
	}
	fh.file.setSize(size)
	return size
}

// Size returns the size of the underlying file
func (fh *RWFileHandle) Size() int64 {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh._size()
}

// Stat returns info about the file
func (fh *RWFileHandle) Stat() (os.FileInfo, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.file, nil
}

// _readAt bytes from the file at off
//
// if release is set then it releases the mutex just before doing the IO
//
// call with lock held
func (fh *RWFileHandle) _readAt(b []byte, off int64, release bool) (n int, err error) {
	defer log.Trace(fh.logPrefix(), "size=%d, off=%d", len(b), off)("n=%d, err=%v", &n, &err)
	if fh.closed {
		return n, ECLOSED
	}
	if fh.writeOnly() {
		return n, EBADF
	}
	if err = fh.openPending(); err != nil {
		return n, err
	}
	if off >= fh._size() { // only after the open, as the cache may have had another version
		return n, io.EOF
	}
	if release {
		// Do the writing with fh.mu unlocked
		fh.mu.Unlock()
	}

	n, err = fh.item.ReadAt(b, off)

	if release {
		fh.mu.Lock()
	}
	return n, err
}

// ReadAt bytes from the file at off
func (fh *RWFileHandle) ReadAt(b []byte, off int64) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh._readAt(b, off, true)
}

// Read bytes from the file
func (fh *RWFileHandle) Read(b []byte) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	n, err = fh._readAt(b, fh.offset, false)
	fh.offset += int64(n)
	return n, err
}

// Seek to new file position
func (fh *RWFileHandle) Seek(offset int64, whence int) (ret int64, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.closed {
		return 0, ECLOSED
	}
	if !fh.opened && offset == 0 && whence != 2 {
		return 0, nil
	}
	if err = fh.openPending(); err != nil {
		return ret, err
	}
	switch whence {
	case io.SeekStart:
		fh.offset = 0
	case io.SeekEnd:
		fh.offset = fh._size()
	}
	fh.offset += offset
	// we don't check the offset - the next Read will
	return fh.offset, nil
}

// _writeAt bytes to the file at off
//
// if release is set then it releases the mutex just before doing the IO
//
// call with lock held
func (fh *RWFileHandle) _writeAt(b []byte, off int64, release bool) (n int, err error) {
	defer log.Trace(fh.logPrefix(), "size=%d, off=%d", len(b), off)("n=%d, err=%v", &n, &err)
	if fh.closed {
		return n, ECLOSED
	}
	if fh.readOnly() {
		return n, EBADF
	}
	if err = fh.openPending(); err != nil {
		return n, err
	}
	fh.writeCalled, fh.changed = true, true
	if release {
		// Do the writing with fh.mu unlocked
		fh.mu.Unlock()
	}
	if fh.flags&os.O_APPEND != 0 {
		// From open(2): Before each write(2), the file offset is
		// positioned at the end of the file, as if with lseek(2).
		n, off, err = fh.item.Append(b)
	} else {
		n, err = fh.item.WriteAt(b, off)
	}
	if release {
		fh.mu.Lock()
	}
	if fh.flags&os.O_APPEND != 0 {
		fh.offset = off
	}
	if err != nil {
		return n, err
	}

	_ = fh._size()
	return n, err
}

// WriteAt bytes to the file at off
func (fh *RWFileHandle) WriteAt(b []byte, off int64) (n int, err error) {
	fh.mu.Lock()
	n, err = fh._writeAt(b, off, true)
	if fh.flags&os.O_APPEND != 0 {
		fh.offset += int64(n)
	}
	fh.mu.Unlock()
	return n, err
}

// Write bytes to the file
func (fh *RWFileHandle) Write(b []byte) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	n, err = fh._writeAt(b, fh.offset, false)
	fh.offset += int64(n)
	return n, err
}

// WriteString a string to the file
func (fh *RWFileHandle) WriteString(s string) (n int, err error) {
	return fh.Write([]byte(s))
}

// Truncate file to given size
//
// Call with mutex held
func (fh *RWFileHandle) _truncate(size int64) (err error) {
	fh.changed = true
	if size == fh._size() {
		return nil
	}
	fh.file.setSize(size)
	return fh.item.Truncate(size)
}

// Truncate file to given size
func (fh *RWFileHandle) Truncate(size int64) (err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.closed {
		return ECLOSED
	}
	if err = fh.openPending(); err != nil {
		return err
	}
	return fh._truncate(size)
}

// Sync commits the current contents of the file to stable storage. Typically,
// this means flushing the file system's in-memory copy of recently written
// data to disk.
func (fh *RWFileHandle) Sync() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.closed {
		return ECLOSED
	}
	if !fh.opened || fh.readOnly() {
		return fh.file.Sync() // other handles may have changed it
	}
	return fh.item.Sync()
}

func (fh *RWFileHandle) logPrefix() string {
	return fmt.Sprintf("%s(%p)", fh.file.Path(), fh)
}

// Chdir changes the current working directory to the file, which must
// be a directory.
func (fh *RWFileHandle) Chdir() error {
	return ENOSYS
}

// Chmod changes the mode of the file to mode.
func (fh *RWFileHandle) Chmod(mode os.FileMode) error {
	return ENOSYS
}

// Chown changes the numeric uid and gid of the named file.
func (fh *RWFileHandle) Chown(uid, gid int) error {
	return ENOSYS
}

// Fd returns the integer Unix file descriptor referencing the open file.
func (fh *RWFileHandle) Fd() uintptr {
	return 0xdeadbeef // FIXME
}

// Name returns the name of the file from the underlying Object.
func (fh *RWFileHandle) Name() string {
	return fh.file.String()
}

// Readdir reads the contents of the directory associated with file.
func (fh *RWFileHandle) Readdir(n int) ([]os.FileInfo, error) {
	return nil, ENOSYS
}

// Readdirnames reads the contents of the directory associated with file.
func (fh *RWFileHandle) Readdirnames(n int) (names []string, err error) {
	return nil, ENOSYS
}
