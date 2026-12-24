//go:build linux

package mount

import (
	"sync"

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
	directWriters int // handles which can write and bypass the page cache
}

// newHandle makes the FUSE handle for an open file and sets the flags for it.
func (fsys *FS) newHandle(handle vfs.Handle, flags fuse.OpenFlags, resp *fuse.OpenResponse) *FileHandle {
	o := &fsys.openFiles
	o.mu.Lock()
	defer o.mu.Unlock()
	node := handle.Node()
	file := o.files[node]
	if file == nil {
		file = &openFile{}
		if o.files == nil {
			o.files = make(map[vfs.Node]*openFile)
		}
		o.files[node] = file
	}
	// With --write-back-cache the kernel is to collect small writes.
	if file.directWriters > 0 || file.handles == 0 && flags.IsWriteOnly() && !fsys.opt.WritebackCache {
		resp.Flags |= fuse.OpenDirectIO
	}
	directWriter := resp.Flags&fuse.OpenDirectIO != 0 && !flags.IsReadOnly()
	file.handles++
	if directWriter {
		file.directWriters++
	}
	return &FileHandle{Handle: handle, released: func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		file.handles--
		if directWriter {
			file.directWriters--
		}
		if file.handles == 0 {
			delete(o.files, node)
		}
	}}
}
