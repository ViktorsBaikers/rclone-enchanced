package teldrive

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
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

// The journal of a mount has an upload which does not fit the file or the options
// any more, as after a cache folder was restored or an option was changed. The
// mount shows the file and sends it anew, but only when the server will not store
// the older one later, and never over a newer file.
func TestWriteBackAfterOutdatedAdmission(t *testing.T) {
	grow := func(t *testing.T, film string) {
		file, err := os.OpenFile(film, os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		_, err = file.WriteString("more")
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	for _, tc := range []struct {
		name      string
		change    func(t *testing.T, film string) // the data of the film in the cache
		option    func(f *Fs)                     // of the next start
		completed bool                            // the first session has stored its file
		same      bool                            // the first session is good
		missing   bool                            // the server does not know the first session
		edit      bool                            // the film was there before and is changed in part
		newer     bool                            // the server has a file from someone else
		read      bool                            // a program reads the film before it is due
		replaced  bool                            // someone else has replaced what the first session stored, by a file with an older time
		moved     bool                            // and has moved it to another name before
		held      bool                            // the film is held as cut off
		aborts    int                             // which fail
		noDelay   bool                            // the next start has no write-back delay, so that nothing tries again
	}{
		{name: "longer", change: grow},
		{name: "longer, no delay", change: grow, noDelay: true},
		{name: "longer, stored", change: grow, completed: true},
		{name: "held, longer", change: grow, held: true},
		{name: "held, longer, stored", change: grow, held: true, completed: true},
		{name: "held, same", change: func(*testing.T, string) {}, held: true},
		{name: "longer, abort fails", change: grow, aborts: 3},
		{name: "edited, longer", change: grow, edit: true},
		{name: "longer, newer file", change: grow, newer: true},
		{name: "upload host", option: func(f *Fs) { f.opt.UploadHost = f.opt.ApiHost }, same: true},
		{name: "channel", option: func(f *Fs) { f.opt.ChannelID = 7 }, same: true},
		{name: "channel, stored", option: func(f *Fs) { f.opt.ChannelID = 7 }, completed: true, same: true},
		{name: "larger chunks", option: func(f *Fs) { f.opt.ChunkSize *= 2 }, same: true},
		{name: "smaller chunks", option: func(f *Fs) { f.opt.ChunkSize /= 2 }},
		{name: "another server", option: func(f *Fs) { f.opt.UploadHost = f.opt.ApiHost }, missing: true},
		{name: "smaller chunks, newer file", option: func(f *Fs) { f.opt.ChunkSize /= 2 }, newer: true},
		{name: "smaller chunks, newer file, read", option: func(f *Fs) { f.opt.ChunkSize /= 2 }, newer: true, read: true},
		{name: "longer, stored, replaced", change: grow, completed: true, replaced: true},
		{name: "upload host, stored, replaced", option: func(f *Fs) { f.opt.UploadHost = f.opt.ApiHost }, completed: true, replaced: true},
		{name: "smaller chunks, stored, replaced", option: func(f *Fs) { f.opt.ChunkSize /= 2 }, completed: true, replaced: true},
		{name: "longer, stored, moved and replaced", change: grow, completed: true, moved: true, replaced: true},
		{name: "stored, replaced", completed: true, replaced: true},
		{name: "edited, longer, session missing", change: grow, edit: true, missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines := b3CaptureLogs(t)
			cacheDir := config.GetCacheDir()
			require.NoError(t, config.SetCacheDir(t.TempDir()))
			t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
			s := newWrapServer(t)
			tried := make(chan struct{}, 1000)
			lost := func() bool { tried <- struct{}{}; return true }
			if tc.completed {
				s.loseDone = func(int) bool { return lost() }
			} else {
				s.failPart = func(int, int) bool { return lost() }
			}
			mount := func(option func(f *Fs), writeBack time.Duration) *vfs.VFS {
				ctx, opt := wrapContext(t), vfscommon.Opt
				opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, rclonefs.Duration(writeBack)
				f := s.plain(ctx, "", false)
				if option != nil {
					option(f)
				}
				return vfs.New(ctx, f, &opt)
			}
			data := bytes.Repeat([]byte("film"), tdhash.BlockSize/4+1)
			if tc.edit {
				s.store("", "film", time.Unix(1000, 0), bytes.Clone(data))
			}
			v := mount(nil, 20*time.Millisecond)
			defer func() { v.Shutdown() }()
			if tc.edit {
				copy(data, "new ")
				fh, err := v.OpenFile("film", os.O_RDWR, 0o600)
				require.NoError(t, err)
				_, err = fh.WriteAt(data[:4], 0)
				require.NoError(t, err)
				require.NoError(t, fh.Close())
			} else {
				require.NoError(t, v.WriteFile("film", data, 0o600))
			}
			<-tried
			v.Shutdown()

			s.mu.Lock()
			s.loseDone, s.failPart = nil, nil
			first := s.sessions[s.order[0]]
			require.Equal(t, map[bool]string{false: "open", true: "completed"}[tc.completed], first.State)
			s.onDelete = func(int) int {
				if tc.aborts--; tc.aborts >= 0 {
					return 503
				}
				return 0
			}
			if tc.missing {
				first.State = "missing"
			}
			if tc.newer {
				s.store("", "film", time.Now().Add(time.Hour), []byte("newer"))
			}
			if tc.moved {
				s.at("film").Name = "moved"
			}
			if tc.replaced {
				s.store("", "film", time.Unix(1000, 0), []byte("newer"))
				tc.newer = true
			}
			stored := len(s.stored)
			s.mu.Unlock()
			if tc.change != nil {
				var film string
				require.NoError(t, filepath.WalkDir(filepath.Join(config.GetCacheDir(), "vfs"), func(path string, _ fs.DirEntry, err error) error {
					if filepath.Base(path) == "film" {
						film = path
					}
					return err
				}))
				tc.change(t, film)
				var err error
				data, err = os.ReadFile(film)
				require.NoError(t, err)
			}

			writeBack := 20 * time.Millisecond
			if tc.noDelay {
				writeBack = 0
			} else if tc.read {
				writeBack = 3 * time.Second
			}
			before := len(lines.String())
			if tc.held {
				require.NoError(t, filepath.WalkDir(filepath.Join(config.GetCacheDir(), "vfsMeta"), func(path string, _ fs.DirEntry, err error) error {
					if filepath.Base(path) == "film" {
						b, err := os.ReadFile(path)
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(path, bytes.Replace(b, []byte("{"), []byte(`{"CutOff":true,`), 1), 0o600))
					}
					return err
				}))
			}
			v = mount(tc.option, writeBack)
			node, err := v.Stat("film")
			require.NoError(t, err, "the mount does not show the file")
			assert.EqualValues(t, len(data), node.Size())
			if tc.read {
				body, err := v.ReadFile("film")
				require.NoError(t, err)
				require.True(t, bytes.Equal(data, body))
			}
			if tc.held {
				require.Eventually(t, func() bool { return strings.Contains(lines.String(), "upload held") }, 20*time.Second, 20*time.Millisecond)
				time.Sleep(time.Second)
				s.mu.Lock()
				assert.Len(t, s.stored, stored)
				s.mu.Unlock()
				assert.NotContains(t, lines.String(), "all of it is sent")
				require.NoError(t, v.WriteFile("film.new", []byte("copied again"), 0o600))
				require.NoError(t, v.Rename("film.new", "film"))
				s.eventually("film", []byte("copied again"))
				return
			}
			if tc.newer {
				require.Eventually(t, func() bool { return strings.Contains(lines.String(), "the remote has another file with this name") },
					20*time.Second, 20*time.Millisecond)
				time.Sleep(200 * time.Millisecond)
			} else {
				s.eventually("film", data)
			}
			if tc.change != nil || tc.option != nil {
				assert.NotContains(t, lines.String()[before:], errAdmissionConflict.Error(), "an error that is solved at once")
			} else {
				require.Eventually(t, func() bool { return strings.Contains(lines.String(), "upload held") }, 20*time.Second, 20*time.Millisecond)
				assert.Equal(t, 1, strings.Count(lines.String()[before:], "Failed to copy: "+errAdmissionConflict.Error()))
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if tc.newer {
				assert.Equal(t, "newer", string(s.content[s.at("film").Id]))
				assert.Len(t, s.stored, stored)
			} else if tc.completed && tc.same {
				assert.Len(t, s.stored, stored)
			} else {
				assert.Len(t, s.stored, stored+1)
			}
			if tc.same {
				assert.Len(t, s.order, 1)
			} else if !tc.completed && !tc.missing {
				assert.Equal(t, "aborted", first.State, "it could still store the older file")
			}
		})
	}
}
