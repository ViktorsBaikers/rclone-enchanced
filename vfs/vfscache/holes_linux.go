package vfscache

import (
	"errors"
	"os"

	"github.com/rclone/rclone/lib/ranges"
	"golang.org/x/sys/unix"
)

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
