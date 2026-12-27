package teldrive

import (
	"bytes"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/tdhash"
	rclonefs "github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// copyCache makes image what a kill leaves of the cache directory.
func copyCache(image string) error {
	from := config.GetCacheDir()
	return filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		to := filepath.Join(image, strings.TrimPrefix(p, from))
		if d.IsDir() {
			return os.MkdirAll(to, 0o700)
		}
		body, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if err = os.WriteFile(to, body, 0o600); err != nil {
			return err
		}
		return os.Chtimes(to, fi.ModTime(), fi.ModTime())
	})
}

// A kill comes while a file is uploaded that was changed in place, that got its
// missing parts for a reader and that nobody reads any more. The next start goes on
// with that upload, whatever the server has of it.
func TestKillDuringUpload(t *testing.T) {
	for _, stored := range []bool{false, true} {
		t.Run(fmt.Sprintf("stored %v", stored), func(t *testing.T) {
			lines := b3CaptureLogs(t)
			cacheDir := config.GetCacheDir()
			require.NoError(t, config.SetCacheDir(t.TempDir()))
			t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
			s := newWrapServer(t)
			var dead, read atomic.Bool
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if dead.Load() {
					panic(http.ErrAbortHandler)
				}
				if strings.Contains(r.URL.Path, "/content") && !read.Load() {
					apiErrorReply(w, http.StatusForbidden, "forbidden")
					return
				}
				s.ServeHTTP(w, r)
			}))
			t.Cleanup(front.Close)
			s.url = front.URL
			mount := func() *vfs.VFS {
				ctx, opt := wrapContext(t), vfscommon.Opt
				opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, rclonefs.Duration(500*time.Millisecond)
				return vfs.New(ctx, s.plain(ctx, "", false), &opt)
			}
			data := bytes.Repeat([]byte("film"), tdhash.BlockSize/4+1)
			s.put("film", 1000, bytes.Clone(data))
			v := mount()
			defer func() { v.Shutdown() }()
			copy(data, "new ")
			fh, err := v.OpenFile("film", os.O_RDWR, 0o600)
			require.NoError(t, err)
			_, err = fh.WriteAt(data[:4], 0)
			require.NoError(t, err)
			require.NoError(t, fh.Close())
			reader, err := v.OpenFile("film", os.O_RDONLY, 0)
			require.NoError(t, err)
			_, err = reader.ReadAt(make([]byte, 4), 0)
			require.NoError(t, err)
			time.Sleep(1100 * time.Millisecond) // more than the precision of the times on the server

			image, killed := t.TempDir(), make(chan struct{})
			kill := func() { // with s.mu
				assert.NoError(t, copyCache(image))
				s.beforeDone, s.onDone = nil, nil
				dead.Store(true)
				close(killed)
			}
			s.mu.Lock()
			if stored {
				s.beforeDone = func(int) { assert.NoError(t, reader.Close()) }
				s.onDone = kill
			} else {
				var once sync.Once
				s.onPart = func(int, int) {
					once.Do(func() {
						s.mu.Lock()
						defer s.mu.Unlock()
						kill()
					})
				}
			}
			s.mu.Unlock()
			read.Store(true)
			<-killed
			v.Shutdown()

			require.NoError(t, config.SetCacheDir(image))
			before := len(lines.String())
			dead.Store(false)
			v = mount()
			require.Eventually(t, func() bool {
				meta, err := filepath.Glob(filepath.Join(image, "vfsMeta", "*", "film"))
				require.NoError(t, err)
				require.Len(t, meta, 1)
				body, err := os.ReadFile(meta[0])
				require.NoError(t, err)
				return !bytes.Contains(body, []byte(`"Dirty": true`))
			}, 20*time.Second, 20*time.Millisecond)
			s.eventually("film", data)
			assert.NotContains(t, lines.String()[before:], "another file with this name")
			assert.Equal(t, 2, s.requested("PUT /api/v1/uploads/"), "parts sent again")
			s.mu.Lock()
			defer s.mu.Unlock()
			assert.Len(t, s.order, 1, "sent again")
			assert.Len(t, s.stored, 2)
		})
	}
}

// The server has a later file with the contents of one that waits for its upload. That
// is taken as uploaded and gets the time of the one that waited.
func TestWaitingFileIsOnServer(t *testing.T) {
	cacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
	s := newWrapServer(t)
	mount := func(writeBack time.Duration) *vfs.VFS {
		ctx, opt := wrapContext(t), vfscommon.Opt
		opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, rclonefs.Duration(writeBack)
		return vfs.New(ctx, s.plain(ctx, "", false), &opt)
	}
	s.put("film", 1000, []byte("base"))
	v := mount(time.Hour)
	defer func() { v.Shutdown() }()
	require.NoError(t, v.WriteFile("film", []byte("mine"), 0o600))
	node, err := v.Stat("film")
	require.NoError(t, err)
	modTime := node.ModTime()
	v.Shutdown()
	s.put("film", time.Now().Add(time.Hour).Unix(), []byte("mine"))
	s.mu.Lock()
	id := s.at("film").Id
	s.mu.Unlock()

	v = mount(20 * time.Millisecond)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.at("film").ModTime.Equal(modTime.Truncate(time.Second))
	}, 20*time.Second, 20*time.Millisecond)
	assert.Zero(t, s.requested("POST /api/v1/uploads"))
	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Equal(t, id, s.at("film").Id)
}
