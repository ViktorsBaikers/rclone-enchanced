//go:build !linux

package local

import "os"

// showsEveryChange reports whether each change of the open file fd from now on
// gives it another ctime than info has. That is only known for Linux.
func showsEveryChange(*os.File, os.FileInfo) bool {
	return false
}
