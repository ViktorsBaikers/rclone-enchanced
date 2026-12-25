package vfs

import (
	"fmt"
	"os"
	"runtime"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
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

// A file that was forgotten and then replaced doesn't take the changes of the
// new one along when the directory moves.
func TestFileReplacedAfterForget(t *testing.T) {
	for _, open := range []bool{false, true} {
		t.Run(fmt.Sprintf("open=%v", open), func(t *testing.T) {
			r, v := newWriteBackVFS(t)
			putRemote(t, r, "a/old", "old content")
			putRemote(t, r, "b/new", "new")
			old, err := v.Stat("a/old")
			require.NoError(t, err)
			if open {
				h, err := old.Open(os.O_RDONLY)
				require.NoError(t, err)
				defer func() { assert.NoError(t, h.Close()) }()
				_, err = h.ReadAt(make([]byte, 3), 0)
				require.NoError(t, err)
			}
			v.root.ForgetAll()
			writeString(t, v, "b/new", "unsent change")
			require.NoError(t, v.Rename("b/new", "a/old"))
			_, err = old.Open(os.O_RDWR)
			assert.ErrorIs(t, err, ESTALE)
			require.NoError(t, v.Rename("a", "c"))
			got, err := v.ReadFile("c/old")
			require.NoError(t, err)
			assert.Equal(t, "unsent change", string(got))
			uploadNow(t, v)
			assert.Equal(t, "unsent change", getRemote(t, r, "c/old"))
			runtime.KeepAlive(old)
		})
	}
}

// A new time after the directory was moved doesn't take the file from its
// handles.
func TestSetModTimeAfterDirRename(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	reader, err := v.OpenFile("a/f", os.O_RDONLY, 0)
	require.NoError(t, err)
	b := make([]byte, 10)
	_, err = reader.ReadAt(b, 0)
	require.NoError(t, err)
	require.NoError(t, v.Rename("a", "b"))
	node, err := v.Stat("b/f")
	require.NoError(t, err)
	require.NoError(t, node.SetModTime(t1))
	h, err := v.OpenFile("b/f", os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = h.WriteAt([]byte("B"), 1)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	_, err = reader.ReadAt(b, 0)
	require.NoError(t, err)
	assert.Equal(t, "0B23456789", string(b))
	require.NoError(t, reader.Close())
}

// The time set while a file is open for writing reaches it at the close, also if
// the directory was moved meanwhile.
func TestPendingModTimeAfterDirRename(t *testing.T) {
	for _, use := range []string{"nothing", "read", "write"} {
		for _, move := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/move=%v", use, move), func(t *testing.T) {
				r, v := newWriteBackVFS(t)
				putRemote(t, r, "a/f", "0123456789")
				h, err := v.OpenFile("a/f", os.O_RDWR, 0)
				require.NoError(t, err)
				switch use {
				case "read":
					_, err = h.ReadAt(make([]byte, 3), 0)
				case "write":
					_, err = h.WriteAt([]byte("0"), 0)
				}
				require.NoError(t, err)
				require.NoError(t, h.Node().SetModTime(t1))
				name := "a/f"
				if move {
					name = "b/f"
					require.NoError(t, v.Rename("a", "b"))
				}
				assert.NoError(t, h.Close())
				if use == "write" {
					uploadNow(t, v)
				}
				o, err := r.Fremote.NewObject(t.Context(), name)
				require.NoError(t, err)
				fstest.AssertTimeEqualWithPrecision(t, name, t1, o.ModTime(t.Context()), r.Fremote.Precision())
			})
		}
	}
}
