//go:build linux

package mount

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An invalidation can keep a killed rclone alive for ever, so a rename sends
// none. It would crash here, as there is no server.
func TestRenameDoesNotInvalidate(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, t.TempDir())
	require.NoError(t, err)
	opt := vfscommon.Opt
	opt.Links = true
	v := vfs.New(ctx, f, &opt)
	defer v.Shutdown()
	fsys := NewFS(v, &mountlib.Options{AttrTimeout: fs.Duration(time.Second)})
	root, err := v.Root()
	require.NoError(t, err)
	d := &Dir{root, fsys}

	resp := &fuse.CreateResponse{LookupResponse: fuse.LookupResponse{EntryValid: time.Minute}}
	_, handle, err := d.Create(ctx, &fuse.CreateRequest{Name: "file", Flags: fuse.OpenWriteOnly}, resp)
	require.NoError(t, err)
	assert.Equal(t, time.Second, resp.EntryValid, "as after a lookup")
	require.NoError(t, handle.(*FileHandle).Release(ctx, &fuse.ReleaseRequest{}))
	_, err = d.Mkdir(ctx, &fuse.MkdirRequest{Name: "dir"})
	require.NoError(t, err)

	require.NoError(t, d.Rename(ctx, &fuse.RenameRequest{OldName: "file", NewName: "file2"}, d))
	_, err = d.Symlink(ctx, &fuse.SymlinkRequest{NewName: "link", Target: "file2"})
	require.NoError(t, err)
	require.NoError(t, d.Rename(ctx, &fuse.RenameRequest{OldName: "link", NewName: "link2"}, d))
	require.NoError(t, d.Rename(ctx, &fuse.RenameRequest{OldName: "dir", NewName: "dir2"}, d))
	time.Sleep(50 * time.Millisecond) // it would be sent in the background
}

// A listed file whose content is lost is not a missing one.
func TestTranslateContentLost(t *testing.T) {
	assert.Equal(t, fuse.Errno(syscall.EIO), translateError(fmt.Errorf("read: %w", fs.ErrorContentLost)))
	assert.Equal(t, fuse.Errno(syscall.ENOSPC), translateError(fmt.Errorf("write: %w", &os.PathError{Op: "write", Err: syscall.ENOSPC})))
	assert.Equal(t, fuse.Errno(syscall.ENOENT), translateError(fmt.Errorf("read: %w", fs.ErrorObjectNotFound)))
}
