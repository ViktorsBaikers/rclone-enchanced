package vfs

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conflictOnceFs refuses uploads with a committed-result conflict while
// refuse is set.
type conflictOnceFs struct {
	fs.Fs
	refuse atomic.Bool
}

func (f *conflictOnceFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if f.refuse.Load() {
		return nil, fmt.Errorf("upload: %w", committedConflict{})
	}
	return f.Fs.Put(ctx, in, src, options...)
}

// The remote has another file under the name of a held one. Neither a rename in
// the mount nor a restart may replace or move it. Only new data may.
func TestConflictKeepsOtherFile(t *testing.T) {
	const own, other = "own data", "the file of another client"
	type state struct {
		*testing.T
		f       *conflictOnceFs
		v       *VFS
		restart func()
	}
	read := func(s *state, name string) string {
		data, err := s.v.ReadFile(name)
		require.NoError(s, err)
		return string(data)
	}
	remote := func(s *state, name string) string {
		o, err := s.f.NewObject(context.Background(), name)
		if err != nil {
			return ""
		}
		in, err := operations.Open(context.Background(), o)
		require.NoError(s, err)
		data, err := io.ReadAll(in)
		require.NoError(s, err)
		require.NoError(s, in.Close())
		return string(data)
	}
	sent := func(s *state, name, data string) {
		require.Eventually(s, func() bool { return remote(s, name) == data }, 15*time.Second, 10*time.Millisecond, name)
		require.Eventually(s, func() bool { return len(queued(s.v)) == 0 }, 15*time.Second, 10*time.Millisecond)
	}
	heldAt := func(s *state, name string) {
		require.Eventually(s, func() bool {
			q := queued(s.v)
			return len(q) == 1 && q[0].Name == name && q[0].Held != ""
		}, 15*time.Second, 10*time.Millisecond, name)
		assert.Contains(s, s.v.cache.HeldItem(name), "conflicts")
		assert.Equal(s, own, read(s, name))
	}
	for _, tc := range []struct {
		name string
		run  func(s *state)
	}{
		{"restart", func(s *state) {
			s.restart()
			heldAt(s, "dir/film")
			assert.Equal(s, other, remote(s, "dir/film"))
		}},
		{"rename", func(s *state) {
			require.NoError(s, s.v.Rename("dir/film", "dir/mine"))
			assert.Equal(s, own, read(s, "dir/mine"))
			assert.Equal(s, other, read(s, "dir/film"))
			heldAt(s, "dir/mine")
			assert.Empty(s, remote(s, "dir/mine"))
			s.restart()
			sent(s, "dir/mine", own)
			assert.Equal(s, other, remote(s, "dir/film"))
			require.NoError(s, s.v.root.readDirTree())
			assert.Equal(s, other, read(s, "dir/film"))
		}},
		{"rename after a restart", func(s *state) {
			s.v.Opt.WriteBack = fs.Duration(time.Hour)
			s.restart()
			require.NoError(s, s.v.Rename("dir/film", "mine"))
			assert.Equal(s, other, remote(s, "dir/film"))
			assert.Empty(s, remote(s, "mine"))
			s.v.Opt.WriteBack = fs.Duration(10 * time.Millisecond)
			s.restart()
			sent(s, "mine", own)
			assert.Equal(s, other, remote(s, "dir/film"))
		}},
		{"rename of the folder", func(s *state) {
			require.NoError(s, s.v.Rename("dir", "dir2"))
			for range 2 {
				heldAt(s, "dir2/film")
				assert.Equal(s, other, remote(s, "dir2/film"))
				s.restart()
			}
		}},
		{"rename onto a third file", func(s *state) {
			require.NoError(s, s.v.Rename("dir/film", "dir/third"))
			for range 2 {
				heldAt(s, "dir/third")
				assert.Equal(s, "third", remote(s, "dir/third"))
				assert.Equal(s, other, remote(s, "dir/film"))
				s.restart()
			}
		}},
		{"rename onto it", func(s *state) {
			for range 2 {
				require.ErrorIs(s, s.v.Rename("dir/third", "dir/film"), EPERM)
				assert.Equal(s, own, read(s, "dir/film"))
				assert.Equal(s, other, remote(s, "dir/film"))
				s.restart()
			}
		}},
		{"other file deleted", func(s *state) {
			o, err := s.f.NewObject(context.Background(), "dir/film")
			require.NoError(s, err)
			require.NoError(s, o.Remove(context.Background()))
			s.restart()
			sent(s, "dir/film", own)
		}},
		{"touch", func(s *state) {
			require.NoError(s, s.v.Chtimes("dir/film", time.Unix(1000, 0), time.Unix(1000, 0)))
			s.restart()
			heldAt(s, "dir/film")
			assert.Equal(s, other, remote(s, "dir/film"))
		}},
		{"write", func(s *state) {
			s.restart()
			fh, err := s.v.OpenFile("dir/film", os.O_WRONLY|os.O_APPEND, 0o600)
			require.NoError(s, err)
			_, err = fh.WriteString(" more")
			require.NoError(s, err)
			require.NoError(s, fh.Close())
			sent(s, "dir/film", own+" more")
		}},
		{"truncate", func(s *state) {
			fh, err := s.v.OpenFile("dir/film", os.O_WRONLY, 0o600)
			require.NoError(s, err)
			require.NoError(s, fh.Truncate(3))
			require.NoError(s, fh.Close())
			s.restart()
			sent(s, "dir/film", own[:3])
		}},
		{"delete", func(s *state) {
			require.NoError(s, s.v.Remove("dir/film"))
			s.restart()
			assert.Empty(s, queued(s.v))
			assert.Empty(s, remote(s, "dir/film"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := fstest.NewRun(t)
			ctx := context.Background()
			previous := config.GetCacheDir()
			require.NoError(t, config.SetCacheDir(t.TempDir()))
			t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
			opt := vfscommon.Opt
			opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(10*time.Millisecond)
			s := &state{T: t, f: &conflictOnceFs{Fs: r.Fremote}}
			s.f.refuse.Store(true)
			s.v = New(ctx, s.f, &opt)
			defer func() { s.v.Shutdown() }()
			require.NoError(t, s.v.Mkdir("dir", 0o700))
			require.NoError(t, s.v.WriteFile("dir/film", []byte(own), 0o600))
			heldAt(s, "dir/film")
			for name, data := range map[string]string{"film": other, "third": "third"} {
				_, err := operations.Rcat(ctx, r.Fremote, path.Join("dir", name), io.NopCloser(strings.NewReader(data)), time.Now(), nil)
				require.NoError(t, err)
			}
			require.NoError(t, s.v.root.readDirTree())
			s.f.refuse.Store(false)
			s.restart = func() {
				opt := s.v.Opt
				s.v.Shutdown()
				s.v = New(ctx, s.f, &opt)
			}
			tc.run(s)
		})
	}
}
