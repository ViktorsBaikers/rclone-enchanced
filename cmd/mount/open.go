//go:build linux

package mount

import (
	"sync"
	"time"

	"bazil.org/fuse"
	"github.com/rclone/rclone/vfs"
)

// openFiles knows how each file is open, to decide which handles bypass the
// page cache of the kernel. That saves a program which only writes a copy in
// memory and a second set of pages. Handles which can also read may need
// readahead or a shared mapping, so they do not start it.
//
// The kernel does not keep the pages of other handles right during such a
// write: a page that is read just before it stays, with zeros behind the old
// end. So while a writer bypasses the page cache, all other handles of the file
// do too. Older pages are no problem, as the kernel drops them at each open.
type openFiles struct {
	mu    sync.Mutex
	files map[vfs.Node]*openFile
}

type openFile struct {
	handles       int
	directWriters map[*FileHandle]struct{} // handles which can write and bypass the page cache
}

// releaseWait is how long an open waits for the release of a closed writer.
const releaseWait = 100 * time.Millisecond

// _closing reports whether the programs seem to have closed all direct writers
// of node. The kernel doesn't wait for a release, so it can be behind the next
// open. Call with the lock held.
func (o *openFiles) _closing(node vfs.Node) bool {
	file := o.files[node]
	if file == nil || len(file.directWriters) == 0 {
		return false
	}
	for fh := range file.directWriters {
		if !fh.flushed.Load() {
			return false
		}
	}
	return true
}

// newHandle makes the FUSE handle for an open file and sets the flags for it.
func (fsys *FS) newHandle(handle vfs.Handle, flags fuse.OpenFlags, resp *fuse.OpenResponse) *FileHandle {
	o := &fsys.openFiles
	o.mu.Lock()
	defer o.mu.Unlock()
	node := handle.Node()
	// A program can map a file that it has just written, and the kernel refuses
	// that for a handle that bypasses the page cache.
	for start := time.Now(); resp.Flags&fuse.OpenDirectIO == 0 && o._closing(node) && time.Since(start) < releaseWait; {
		o.mu.Unlock()
		time.Sleep(time.Millisecond)
		o.mu.Lock()
	}
	file := o.files[node]
	if resp.Flags&fuse.OpenDirectIO == 0 && o._closing(node) { // as a log does that a shell and its programs write to: don't wait again
		for fh := range file.directWriters {
			fh.flushed.Store(false)
		}
	}
	if file == nil {
		file = &openFile{directWriters: make(map[*FileHandle]struct{})}
		if o.files == nil {
			o.files = make(map[vfs.Node]*openFile)
		}
		o.files[node] = file
	}
	// With --write-back-cache the kernel is to collect small writes.
	if len(file.directWriters) > 0 || file.handles == 0 && flags.IsWriteOnly() && !fsys.opt.WritebackCache {
		resp.Flags |= fuse.OpenDirectIO
	}
	fh := &FileHandle{Handle: handle}
	file.handles++
	if resp.Flags&fuse.OpenDirectIO != 0 && !flags.IsReadOnly() {
		file.directWriters[fh] = struct{}{}
	}
	fh.released = func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		file.handles--
		delete(file.directWriters, fh)
		if file.handles == 0 {
			delete(o.files, node)
		}
	}
	return fh
}
