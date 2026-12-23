package vfs

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// truncate(2) by name works for a file with changes that wait for their upload.
func TestTruncateByNameBeforeUpload(t *testing.T) {
	for _, state := range []string{"new", "edited", "after a restart"} {
		for _, size := range []int64{0, 3, 8, 12} {
			t.Run(state, func(t *testing.T) {
				r, _, v := newHookVFS(t)
				putRemote(t, r, "edited", "12345678 and more")
				name := "edited"
				if state != "edited" {
					name = "f"
				}
				mustWrite(t, v, name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, "contents")
				if state == "after a restart" {
					v = restartVFS(t, v)
				}
				node, err := v.Stat(name)
				require.NoError(t, err)
				require.NoError(t, node.Truncate(size))
				want := ("contents" + strings.Repeat("\x00", 4))[:size]
				assert.Equal(t, want, mustRead(t, v, name))
				assert.Equal(t, size, node.Size())
				uploadNow(t, v)
				assert.Equal(t, want, getRemote(t, r, name))
			})
		}
	}
}
