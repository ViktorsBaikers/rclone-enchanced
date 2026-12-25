package vfs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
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

// A file that was cut off waits for a complete one, which a program like rsync
// moves over it. No other file replaces it once its upload was refused.
func TestRenameOverCutOffFile(t *testing.T) {
	r, _, v := newHookVFS(t)
	for _, dir := range []string{"dir", "other"} {
		require.NoError(t, v.Mkdir(dir, 0o777))
	}
	for _, name := range []string{"a", "b", "c", "d", "dir/e", "cut"} {
		r.WriteObject(context.Background(), name, "good "+name, time.Now().Add(-time.Hour))
		mustWrite(t, v, name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, "half")
	}
	v.Shutdown()
	meta := filepath.Join(config.GetCacheDir(), "vfsMeta", r.Fremote.Name(), filepath.FromSlash(r.Fremote.Root()))
	for _, name := range []string{"a", "b", "c", "d", "dir/e", "cut"} {
		osPath := filepath.Join(meta, filepath.FromSlash(name))
		body, err := os.ReadFile(osPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(osPath, []byte(strings.Replace(string(body), "{", `{"CutOff":true,`, 1)), 0o600))
	}
	v = restartVFS(t, v, func(opt *vfscommon.Options) { opt.WriteBack = fs.Duration(10 * time.Millisecond) })
	isHeld := func(name string) func() bool { return func() bool { return v.cache.HeldItem(name) != "" } }
	for _, name := range []string{"a", "b", "c", "d", "dir/e", "cut"} {
		require.Eventually(t, isHeld(name), 10*time.Second, time.Millisecond, name)
	}
	remote := func(name string) string {
		body, _ := os.ReadFile(filepath.Join(r.Fremote.Root(), filepath.FromSlash(name)))
		return string(body)
	}
	sent := func(name, want string) {
		t.Helper()
		require.Eventually(t, func() bool { return remote(name) == want && v.cache.DirtyItem(name) == nil }, 10*time.Second, time.Millisecond)
	}

	// While its program writes it, the new file is not complete either.
	fh, err := v.OpenFile("new", os.O_CREATE|os.O_WRONLY, 0o666)
	require.NoError(t, err)
	_, err = fh.WriteString("complete")
	require.NoError(t, err)
	require.ErrorIs(t, v.Rename("new", "a"), EPERM)
	require.NoError(t, fh.Close())
	require.NoError(t, v.Rename("new", "a"))
	sent("a", "complete")

	mustWrite(t, v, "new", os.O_CREATE|os.O_WRONLY, "complete")
	sent("new", "complete")
	require.NoError(t, v.Rename("new", "b"), "a file that is on the remote already")
	sent("b", "complete")
	require.NoError(t, v.Rename("a", "c"), "and one that has come to its name so")
	sent("c", "complete")

	require.ErrorIs(t, v.Rename("cut", "d"), EPERM)
	require.ErrorIs(t, v.Rename("other", "dir"), EPERM)
	for _, name := range []string{"d", "dir/e", "cut"} {
		assert.Equal(t, "good "+name, remote(name))
		assert.Equal(t, "half", mustRead(t, v, name))
		assert.True(t, isHeld(name)())
	}
	assert.Len(t, queued(v), 3)
}

// A new file that was cut off gets the name of a file on the remote, and nothing
// in the cache tells of that one. Its line says what a delete does.
func TestCutOffFileRenamedOverRemoteFile(t *testing.T) {
	r, _, v := newHookVFS(t)
	r.WriteObject(context.Background(), "film", "good", time.Now().Add(-time.Hour))
	mustWrite(t, v, "part", os.O_CREATE|os.O_WRONLY, "half")
	v.Shutdown()
	osPath := filepath.Join(config.GetCacheDir(), "vfsMeta", r.Fremote.Name(), filepath.FromSlash(r.Fremote.Root()), "part")
	body, err := os.ReadFile(osPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(osPath, []byte(strings.Replace(string(body), "{", `{"CutOff":true,`, 1)), 0o600))
	v = restartVFS(t, v)
	require.NoError(t, v.Rename("part", "film"))
	var logged bytes.Buffer
	fs.SetLogger(slog.NewTextHandler(&logged, nil))
	t.Cleanup(func() { fs.SetLogger(slog.Default().Handler()) })
	v = restartVFS(t, v)
	fs.SetLogger(slog.Default().Handler())
	assert.Contains(t, logged.String(), "move that over it; if the remote has a file with this name, deleting this one here also deletes that one")
	assert.Equal(t, "half", mustRead(t, v, "film"))
	remote := filepath.Join(r.Fremote.Root(), "film")
	assert.FileExists(t, remote)
	require.NoError(t, v.Remove("film"))
	assert.NoFileExists(t, remote)
}
