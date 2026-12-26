package vfscache

import (
	"errors"
	"os"
	"syscall"
	"time"

	"github.com/rclone/rclone/lib/ranges"
	"golang.org/x/sys/unix"
)

// startWrite starts writing f to the disk and does not wait for it. A power cut
// after a rename can leave a file empty whose data was not on its way. ext4 does
// the same by itself, but only if the rename replaces a file, xfs and btrfs never.
// It is replaced in tests.
var startWrite = func(f *os.File) {
	_ = unix.SyncFileRange(int(f.Fd()), 0, 0, unix.SYNC_FILE_RANGE_WRITE)
}

// withoutHoles returns the parts of rs for which the file has data. A file system
// that does not know its holes reports data everywhere.
func withoutHoles(fd *os.File, rs ranges.Ranges) (found ranges.Ranges, err error) {
	// Blocks that were reserved but never written count as data once their zeros
	// are in memory.
	_ = unix.Fadvise(int(fd.Fd()), 0, 0, unix.FADV_DONTNEED)
	for _, r := range rs {
		for pos := r.Pos; pos < r.End(); {
			start, err := unix.Seek(int(fd.Fd()), pos, unix.SEEK_DATA)
			if errors.Is(err, unix.ENXIO) || err == nil && start >= r.End() {
				break // no more data
			} else if err != nil {
				return nil, err
			}
			end, err := unix.Seek(int(fd.Fd()), start, unix.SEEK_HOLE)
			if err != nil {
				return nil, err
			}
			pos = min(end, r.End())
			found = append(found, ranges.Range{Pos: start, Size: pos - start})
		}
	}
	return found, nil
}

// knowsHoles reports whether what withoutHoles leaves out was never written or is
// lost. ZFS also has holes where zeros were written, others were not tried. It is
// replaced in tests.
var knowsHoles = func(fd *os.File) bool {
	var st unix.Statfs_t
	if unix.Fstatfs(int(fd.Fd()), &st) != nil {
		return false
	}
	switch uint32(st.Type) { //nolint:gosec // it is signed on 32 bits
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.TMPFS_MAGIC:
		return true
	}
	return false
}

// changeTime returns when a file was last changed in any way, which no program can
// set. It is replaced in tests.
var changeTime = func(fi os.FileInfo) time.Time {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return time.Unix(int64(st.Ctim.Sec), int64(st.Ctim.Nsec)) //nolint:unconvert // 32 bits on some
	}
	return fi.ModTime()
}
