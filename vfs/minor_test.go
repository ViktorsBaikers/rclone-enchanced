package vfs

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/rclone/rclone/fs/config"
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

// An interrupted move that can not be finished concerns that file only.
func TestStartWithUnfinishableMove(t *testing.T) {
	for _, what := range []string{"directory", "data", "metadata"} {
		t.Run(what, func(t *testing.T) {
			_, _, v := newHookVFS(t)
			mustWrite(t, v, "other", os.O_CREATE|os.O_WRONLY, "other contents")
			mustWrite(t, v, "x", os.O_CREATE|os.O_WRONLY, "contents of x")
			stats := v.cache.Stats()
			data, meta := stats["path"].(string), stats["pathMeta"].(string)
			v = restartVFS(t, v) // has everything saved
			body, err := os.ReadFile(filepath.Join(meta, "x"))
			require.NoError(t, err)
			fi, err := os.Stat(filepath.Join(data, "x"))
			require.NoError(t, err)
			id := reflect.Indirect(reflect.ValueOf(fi.Sys())).FieldByName("Ino")
			if !id.IsValid() {
				t.Skip("needs inode numbers")
			}
			body = []byte(strings.Replace(string(body), "{", fmt.Sprintf(`{"MoveFrom":"x","MoveTo":"d/y","MoveData":"%d",`, id.Uint()), 1))
			root := config.GetCacheDir()
			rel, err := filepath.Rel(filepath.Join(root, "vfsMeta"), meta)
			require.NoError(t, err)
			tmp := filepath.Join(root, "vfsMeta", "#vfsMetaTmp", rel)
			v.Shutdown()
			require.NoError(t, os.WriteFile(filepath.Join(tmp, "move-.admission-1"), body, 0o600))
			switch what {
			case "directory":
				require.NoError(t, os.WriteFile(filepath.Join(data, "d"), nil, 0o600))
			case "data":
				require.NoError(t, os.MkdirAll(filepath.Join(data, "d", "y"), 0o700))
			case "metadata":
				require.NoError(t, os.MkdirAll(filepath.Join(meta, "d", "y", "z"), 0o700))
			}
			v = restartVFS(t, v)
			require.NotNil(t, v.cache)
			assert.Equal(t, "other contents", mustRead(t, v, "other"))
			if what == "metadata" { // the data has moved already
				kept, err := filepath.Glob(filepath.Join(data, "d", "y.#vfs-unreadable-meta-*"))
				require.NoError(t, err)
				require.Len(t, kept, 1)
				body, err := os.ReadFile(kept[0])
				require.NoError(t, err)
				assert.Equal(t, "contents of x", string(body))
			} else {
				assert.Equal(t, "contents of x", mustRead(t, v, "x"))
			}
			_, err = os.Stat(filepath.Join(tmp, "move-.admission-1"))
			assert.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}
