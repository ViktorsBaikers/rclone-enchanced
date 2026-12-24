//go:build !linux

package vfscache

import (
	"os"

	"github.com/rclone/rclone/lib/ranges"
)

// startWrite does nothing, as only Linux can start a write without waiting for it.
var startWrite = func(*os.File) {}

// withoutHoles returns rs, as nothing is known of the holes here.
func withoutHoles(_ *os.File, rs ranges.Ranges) (ranges.Ranges, error) {
	return rs, nil
}
