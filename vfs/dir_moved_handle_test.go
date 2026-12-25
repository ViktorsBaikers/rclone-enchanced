package vfs

import (
	"os"
	"testing"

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
