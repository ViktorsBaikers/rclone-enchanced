package vfscache

import (
	"fmt"
	"os"
	"syscall"

	"github.com/rclone/rclone/lib/file"
)

// dataID identifies the file at osPath whatever name it gets. A copy of the file
// has another number, but the same size and time.
func dataID(osPath string) (id string, err error) {
	f, err := file.Open(osPath)
	if os.IsNotExist(err) {
		return noData, nil
	} else if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	var info syscall.ByHandleFileInformation
	if err = syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info); err != nil {
		return "", err
	}
	number := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
	size := uint64(info.FileSizeHigh)<<32 | uint64(info.FileSizeLow)
	return fmt.Sprint(number, size, info.LastWriteTime.Nanoseconds()), nil
}

// sizeOnDisk returns the size of the file, as its holes are not known here.
func sizeOnDisk(fi os.FileInfo) int64 {
	return fi.Size()
}
