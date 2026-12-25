//go:build !linux

package vfscache

import (
	"os"
	"time"

	"github.com/rclone/rclone/lib/ranges"
)

// startWrite does nothing, as only Linux can start a write without waiting for it.
var startWrite = func(*os.File) {}

// withoutHoles returns rs, as nothing is known of the holes here.
func withoutHoles(_ *os.File, rs ranges.Ranges) (ranges.Ranges, error) {
	return rs, nil
}

// knowsHoles reports false, as nothing is known of the holes here. It is replaced
// in tests.
var knowsHoles = func(*os.File) bool { return false }

// changeTime returns when the data was last changed. It is replaced in tests.
var changeTime = func(fi os.FileInfo) time.Time { return fi.ModTime() }
