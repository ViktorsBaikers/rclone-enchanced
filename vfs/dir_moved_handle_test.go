package vfs

import (
	"os"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Handles go on with their file after its directory was moved.
func TestHandleFollowsDirRename(t *testing.T) {
	for _, before := range []string{"nothing", "read", "other read", "write"} {
		t.Run(before, func(t *testing.T) {
			r, v := newWriteBackVFS(t)
			putRemote(t, r, "a/f", "0123456789")
			h, err := v.OpenFile("a/f", os.O_RDWR, 0)
			require.NoError(t, err)
			reader, err := v.OpenFile("a/f", os.O_RDONLY, 0)
			require.NoError(t, err)
			want := "0B23456789"
			switch before {
			case "read":
				_, err = h.ReadAt(make([]byte, 3), 0)
			case "other read":
				_, err = reader.ReadAt(make([]byte, 3), 0)
			case "write":
				want = "AB23456789"
				_, err = h.WriteAt([]byte("A"), 0)
			}
			require.NoError(t, err)
			require.NoError(t, v.Rename("a", "b"))
			_, err = h.WriteAt([]byte("B"), 1)
			require.NoError(t, err)
			b := make([]byte, 10)
			_, err = reader.ReadAt(b, 0)
			assert.NoError(t, err)
			assert.Equal(t, want, string(b))
			require.NoError(t, reader.Close())
			require.NoError(t, h.Close())
			got, err := v.ReadFile("b/f")
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
			uploadNow(t, v)
			assert.Equal(t, want, getRemote(t, r, "b/f"))
		})
	}
}

// A mount goes on using a file it knows after the directory was forgotten and
// the file was renamed.
func TestFileRenameAfterForget(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	node, err := v.Stat("a/f")
	require.NoError(t, err)
	v.root.ForgetAll()
	require.NoError(t, v.Rename("a", "b"))
	assert.Equal(t, "b/f", node.Path())
	v.root.ForgetAll()
	require.NoError(t, v.Rename("b", "a"))
	require.NoError(t, v.Rename("a/f", "a/g"))
	assert.Equal(t, "a/g", node.Path())
	h, err := node.Open(os.O_RDWR)
	require.NoError(t, err)
	_, err = h.WriteAt([]byte("B"), 1)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	uploadNow(t, v)
	assert.Equal(t, "0B23456789", getRemote(t, r, "a/g"))
	_, err = r.Fremote.NewObject(t.Context(), "a/f")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
}

// The remote has moved the directory already and the VFS has not yet: the hash
// of the file can't be read, but it still is the version in the cache.
func TestOpenDuringDirRename(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	h, err := v.OpenFile("a/f", os.O_RDWR, 0)
	require.NoError(t, err)
	reader, err := v.OpenFile("a/f", os.O_RDONLY, 0)
	require.NoError(t, err)
	b := make([]byte, 10)
	_, err = reader.ReadAt(b, 0)
	require.NoError(t, err)
	require.NoError(t, operations.DirMove(t.Context(), r.Fremote, "a", "b"))
	_, err = h.WriteAt([]byte("B"), 1)
	require.NoError(t, err)
	_, err = reader.ReadAt(b, 0)
	assert.NoError(t, err)
	assert.Equal(t, "0B23456789", string(b))
	require.NoError(t, reader.Close())
	require.NoError(t, h.Close())
	require.NoError(t, operations.DirMove(t.Context(), r.Fremote, "b", "a"))
	uploadNow(t, v)
	assert.Equal(t, "0B23456789", getRemote(t, r, "a/f"))
}
