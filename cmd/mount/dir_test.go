//go:build linux

package mount

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	fusefs "bazil.org/fuse/fs"
	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/log"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An invalidation can keep a killed rclone alive for ever, so only the rename
// of a directory, whose children need it, sends one, and that of a file or a
// link does not.
func TestRenameInvalidates(t *testing.T) {
	ctx := context.Background()
	ci := fs.GetConfig(ctx)
	oldLevel, oldHandlerLevel := ci.LogLevel, log.Handler.SetLevel(slog.LevelDebug)
	ci.LogLevel = fs.LogLevelDebug
	defer func() {
		ci.LogLevel = oldLevel
		log.Handler.SetLevel(oldHandlerLevel)
	}()
	f, err := fs.NewFs(ctx, t.TempDir())
	require.NoError(t, err)
	opt := vfscommon.Opt
	opt.Links = true
	v := vfs.New(ctx, f, &opt)
	defer v.Shutdown()
	fsys := NewFS(v, &mountlib.Options{AttrTimeout: fs.Duration(time.Second)})
	fsys.server = fusefs.New(nil, nil)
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

	sent := make(chan string, 2)
	log.Handler.SetOutput(func(_ slog.Level, text string) {
		if _, name, ok := strings.Cut(text, "Failed to invalidate "); ok { // there is no kernel
			sent <- name
		}
	})
	defer log.Handler.ResetOutput()
	require.NoError(t, d.Rename(ctx, &fuse.RenameRequest{OldName: "file", NewName: "file2"}, d))
	_, err = d.Symlink(ctx, &fuse.SymlinkRequest{NewName: "link", Target: "file2"})
	require.NoError(t, err)
	require.NoError(t, d.Rename(ctx, &fuse.RenameRequest{OldName: "link", NewName: "link2"}, d))
	time.Sleep(50 * time.Millisecond) // it is sent in the background
	require.NoError(t, d.Rename(ctx, &fuse.RenameRequest{OldName: "dir", NewName: "dir2"}, d))
	assert.Contains(t, <-sent, `"dir2"`)
}

// A listed file whose content is lost is not a missing one.
func TestTranslateContentLost(t *testing.T) {
	assert.Equal(t, fuse.Errno(syscall.EIO), translateError(fmt.Errorf("read: %w", fs.ErrorContentLost)))
	assert.Equal(t, fuse.Errno(syscall.ENOSPC), translateError(fmt.Errorf("write: %w", &os.PathError{Op: "write", Err: syscall.ENOSPC})))
	assert.Equal(t, fuse.Errno(syscall.ENOENT), translateError(fmt.Errorf("read: %w", fs.ErrorObjectNotFound)))
}
