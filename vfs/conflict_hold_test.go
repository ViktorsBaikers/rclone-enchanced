package vfs

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type committedConflict struct{}

func (committedConflict) Error() string        { return "committed conflict" }
func (committedConflict) UploadConflict() bool { return true }

// conflictPutFs rejects every upload with a committed-result conflict.
type conflictPutFs struct{ fs.Fs }

func (f *conflictPutFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return nil, fmt.Errorf("upload: %w", committedConflict{})
}

func queued(v *VFS) []writeback.QueueInfo {
	return v.cache.Queue()["queue"].([]writeback.QueueInfo)
}

// Without guarded upload a conflict hold protects the name, not the file: an
// explicit rename or remove works, a rename onto it is refused.
func TestConflictHeldFileRenameRemove(t *testing.T) {
	r := fstest.NewRun(t)
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(10 * time.Millisecond)
	v := New(context.Background(), &conflictPutFs{Fs: r.Fremote}, &opt)
	t.Cleanup(v.Shutdown)

	const reason = "upload conflicts with a committed result"
	require.NoError(t, v.WriteFile("a.txt", []byte("held bytes"), 0o600))
	require.Eventually(t, func() bool {
		return v.cache.HeldItem("a.txt") != ""
	}, 15*time.Second, 5*time.Millisecond)

	require.NoError(t, v.WriteFile("c.txt", []byte("other"), 0o600))
	require.ErrorIs(t, v.Rename("c.txt", "a.txt"), EPERM, "a rename onto a held file would overwrite its bytes")
	got, err := v.ReadFile("a.txt")
	require.NoError(t, err)
	assert.Equal(t, "held bytes", string(got))

	require.NoError(t, v.Rename("a.txt", "b.txt"))
	assert.Contains(t, v.cache.HeldItem("b.txt"), reason)
	assert.Empty(t, v.cache.HeldItem("a.txt"))

	require.NoError(t, v.Remove("b.txt"))
	for _, q := range queued(v) {
		assert.NotEqual(t, "b.txt", q.Name)
		assert.Empty(t, q.Held)
	}
	assert.False(t, v.cache.Exists("b.txt"))
}
