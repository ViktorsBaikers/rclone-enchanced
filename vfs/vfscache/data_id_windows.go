package vfscache

import (
	"os"
	"strconv"
	"syscall"

	"github.com/rclone/rclone/lib/file"
)

// dataID identifies the file at osPath whatever name it gets.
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
	return strconv.FormatUint(uint64(info.FileIndexHigh)<<32|uint64(info.FileIndexLow), 10), nil
}
