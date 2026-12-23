package vfs

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Renaming the directory of a file while it is listed is not a data race.
func TestFileRenameDirRace(t *testing.T) {
	_, _, f, _ := fileCreate(t, 0)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			f.renameDir("dir", "dir", nil)
			f.setSymlink()
		}
	}()
	for range 100 {
		_, _ = f.Path(), f.IsSymlink()
	}
	<-done
	assert.Equal(t, "dir/file1", f.Path())
}
