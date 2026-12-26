package teldrive

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	iofs "io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The server has no session for an upload any more: its file was stored, but the
// client does not know, and then the file was deleted. The next attempt sends it
// again, unless the destination has a file: the same one needs no upload, and
// another one is newer and stays.
func TestMissingSession(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remove func(s *wrapServer, c *changedSource) // after the first attempt, with the lock
		sent   int                                   // uploads
		ok     bool
	}{
		{name: "purged", sent: 2, ok: true, remove: func(s *wrapServer, _ *changedSource) { delete(s.files, s.stored[0]) }},
		{name: "in the trash", sent: 2, ok: true, remove: func(s *wrapServer, _ *changedSource) { s.trash(s.stored[0]) }},
		{name: "same content", sent: 1, ok: true, remove: func(s *wrapServer, c *changedSource) { s.foreign(c.data) }},
		{name: "other content", sent: 1, remove: func(s *wrapServer, c *changedSource) {
			s.foreign(append([]byte("newer"), c.data[5:]...))
		}},
		{name: "other size", sent: 1, remove: func(s *wrapServer, c *changedSource) { s.foreign(c.data[1:]) }},
		{name: "other time", sent: 1, remove: func(s *wrapServer, c *changedSource) { s.foreign(c.data).ModTime = time.Unix(2000, 0) }},
		{name: "without a hash", sent: 1, remove: func(s *wrapServer, c *changedSource) { s.foreign(c.data).Hash = nil }},
		{name: "other encryption", sent: 1, remove: func(s *wrapServer, c *changedSource) { s.foreign(c.data).Encryption = true }},
	} {
		for _, streams := range []int{0, 4} {
			t.Run(tc.name+map[int]string{0: "/one stream", 4: "/parallel"}[streams], func(t *testing.T) {
				ctx, s, c := journalContext(t), newWrapServer(t), newChangedSource(t)
				fs.GetConfig(ctx).MultiThreadStreams, fs.GetConfig(ctx).MultiThreadCutoff = streams, 1
				f := s.plain(ctx, "", false)
				send := func() error {
					_, err := operations.Copy(ctx, f, nil, "film", c.object(ctx))
					return err
				}
				s.loseDone = func(int) bool { return true }
				require.Error(t, send())
				require.Len(t, s.stored, 1)
				s.loseDone = nil
				parts := s.requested("PUT ")
				tc.remove(s, c)
				err := send()
				assert.Len(t, s.order, tc.sent)
				if !tc.ok {
					var conflict interface{ UploadConflict() bool }
					require.ErrorAs(t, err, &conflict)
					assert.Equal(t, parts, s.requested("PUT "))
					assert.Equal(t, s.stored[1], s.at("film").Id)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, parts*tc.sent, s.requested("PUT "))
				assert.Len(t, s.stored, 2)
				requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
			})
		}
	}
}

// journalContext is the context of a write-back: its journal keeps the session.
func journalContext(t *testing.T) context.Context {
	return fs.WithUploadAdmissionStore(wrapContext(t), &reformattingJournal{b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}}})
}

// foreign replaces the file with one from another client.
func (s *wrapServer) foreign(data []byte) *api.FileInfo {
	file := s.store("", "film", time.Unix(1000, 0), data)
	file.MimeType = s.sessions[s.order[0]].MimeType
	return file
}

// The source is proven again after its bytes were compared with the file at the
// destination: a change in between keeps it from being deleted.
func TestMissingSessionChangedSource(t *testing.T) {
	ctx, s, c := journalContext(t), newWrapServer(t), newChangedSource(t)
	f, src := s.plain(ctx, "", false), c.object(ctx)
	s.loseDone = func(int) bool { return true }
	_, err := f.Put(ctx, bytes.NewReader(c.data), src)
	require.Error(t, err)
	s.trash(s.stored[0])
	s.foreign(c.data).Name = "source"
	old := c.data
	c.change(4, "late")
	_, err = f.Put(ctx, bytes.NewReader(old), src)
	require.ErrorContains(t, err, "changed before upload completion")
	assert.Len(t, s.order, 1)
}

// Only the answer of TelDrive for the session itself tells that it is missing.
func TestMissingSessionOtherAnswers(t *testing.T) {
	for name, answer := range map[string]func(http.ResponseWriter){
		"proxy": func(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) },
		"foreign JSON": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"no such upstream"}`)
		},
		"other code":   func(w http.ResponseWriter) { apiErrorReply(w, http.StatusNotFound, "route_not_found") },
		"other status": func(w http.ResponseWriter) { apiErrorReply(w, http.StatusForbidden, "not_found") },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, s, c := journalContext(t), newWrapServer(t), newChangedSource(t)
			f := s.plain(ctx, "", false)
			c.interrupted(ctx, s, f)
			s.sessions[s.order[0]].State, s.onMissing = "missing", answer
			require.Error(t, c.upload(ctx, f))
			assert.Len(t, s.order, 1)
			assert.Empty(t, s.stored)
		})
	}
	t.Run("parts", func(t *testing.T) {
		ctx, s, c := journalContext(t), newWrapServer(t), newChangedSource(t)
		f := s.plain(ctx, "", false)
		c.interrupted(ctx, s, f)
		s.failGet = "parts missing"
		require.Error(t, c.upload(ctx, f))
		assert.Len(t, s.order, 1)
	})
}

// writeBackMount returns a mount of s with an empty cache, and what starts it
// again. The answer to its first upload is lost, and then change runs with the
// lock of s.
func writeBackMount(t *testing.T, s *wrapServer, change func()) (v *vfs.VFS, restart func() *vfs.VFS) {
	s.loseDone = func(int) bool {
		s.loseDone = nil
		change()
		return true
	}
	return mountOf(t, s, "")
}

// mountOf returns a mount of the folder root of s with an empty cache, and what
// starts it again.
func mountOf(t *testing.T, s *wrapServer, root string) (v *vfs.VFS, restart func() *vfs.VFS) {
	b3CaptureLogs(t) // no other logger while a mount runs
	cacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
	mount := func() *vfs.VFS {
		ctx, opt := wrapContext(t), vfscommon.Opt
		opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(20*time.Millisecond)
		return vfs.New(ctx, s.plain(ctx, root, false), &opt)
	}
	v = mount()
	t.Cleanup(func() { v.Shutdown() })
	return v, func() *vfs.VFS {
		v.Shutdown()
		v = mount()
		return v
	}
}

func (s *wrapServer) eventually(name string, data []byte) {
	s.t.Helper()
	require.Eventually(s.t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		file := s.at(name)
		return file != nil && bytes.Equal(s.content[file.Id], data)
	}, 20*time.Second, 20*time.Millisecond)
}

// eventuallyQueued waits until the only file that v has to send is as wanted.
func eventuallyQueued(t *testing.T, v *vfs.VFS, wanted func(writeback.QueueInfo) bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		out, err := rc.Calls.Get("vfs/queue").Fn(t.Context(), rc.Params{"fs": fs.ConfigString(v.Fs())})
		require.NoError(t, err)
		queue := out["queue"].([]writeback.QueueInfo)
		return len(queue) == 1 && wanted(queue[0])
	}, 20*time.Second, 20*time.Millisecond)
}

// The write-back of a mount sends the file in the end, although its journal
// names a session that is missing.
func TestWriteBackAfterMissingSession(t *testing.T) {
	s := newWrapServer(t)
	lost := make(chan struct{})
	v, restart := writeBackMount(t, s, func() {
		delete(s.files, s.stored[0])
		close(lost)
	})
	data := bytes.Repeat([]byte("film"), tdhash.BlockSize/4)
	require.NoError(t, v.WriteFile("film", data, 0o600))
	<-lost
	restart()
	s.eventually("film", data)
}

// Another client has replaced the file of a mount before the mount knew that it
// was stored. A rename in the mount leaves that file where it is, and a rename
// of the folder, which moves it too, does not let the own file replace it.
func TestWriteBackHeldRename(t *testing.T) {
	own, other := []byte("own data"), []byte("newer")
	for _, folder := range []bool{false, true} {
		for _, early := range []bool{false, true} { // the mount starts again before the rename
			t.Run(fmt.Sprintf("folder=%v/restart=%v", folder, early), func(t *testing.T) {
				s := newWrapServer(t)
				s.put("dir", 0, nil)
				held := func(q writeback.QueueInfo) bool { return q.Held != "" }
				v, restart := writeBackMount(t, s, func() { s.store(s.at("dir").Id, "film", time.Unix(1000, 0), other) })
				require.NoError(t, v.WriteFile("dir/film", own, 0o600))
				eventuallyQueued(t, v, held)
				id := s.stored[1]
				if early {
					v = restart()
				}
				if !folder {
					require.NoError(t, v.Rename("dir/film", "dir/mine"))
					got, err := v.ReadFile("dir/film")
					require.NoError(t, err)
					assert.Equal(t, other, got)
					restart()
					s.eventually("dir/mine", own)
				} else {
					require.NoError(t, v.Rename("dir", "dir2"))
					v = restart()
					eventuallyQueued(t, v, held)
					got, err := v.ReadFile("dir2/film")
					require.NoError(t, err)
					assert.Equal(t, own, got)
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				assert.Equal(t, id, s.at(map[bool]string{false: "dir/film", true: "dir2/film"}[folder]).Id)
			})
		}
	}
}

// The folder of a file is deleted on the server, together with the file, before
// the mount knew that it was stored. The error names the folder. The file is
// not sent, also if the folder is made again, until it is moved or written.
func TestWriteBackFolderGone(t *testing.T) {
	own := []byte("own data")
	for dir, act := range map[string]func(v *vfs.VFS) (remote string, data []byte, err error){
		"move": func(v *vfs.VFS) (string, []byte, error) {
			return "film", own, v.Rename("move/film", "film")
		},
		"write": func(v *vfs.VFS) (string, []byte, error) {
			return "write/film", []byte("again"), v.WriteFile("write/film", []byte("again"), 0o600)
		},
	} {
		t.Run(dir, func(t *testing.T) {
			s := newWrapServer(t)
			s.put(dir, 0, nil)
			v, restart := writeBackMount(t, s, func() { s.trash(s.at(dir).Id) })
			require.NoError(t, v.WriteFile(dir+"/film", own, 0o600))
			refused := func(q writeback.QueueInfo) bool { return q.Tries > 1 && !q.Uploading }
			eventuallyQueued(t, v, refused)
			require.Contains(t, b3LogSink.String(), fmt.Sprintf(`the folder \"%s\" of this file was deleted on the server`, dir))
			s.put(dir, 0, nil)
			v = restart()
			eventuallyQueued(t, v, refused)
			got, err := v.ReadFile(dir + "/film")
			require.NoError(t, err)
			assert.Equal(t, own, got)
			s.mu.Lock()
			assert.Nil(t, s.at(dir+"/film"))
			s.mu.Unlock()
			remote, data, err := act(v)
			require.NoError(t, err)
			s.eventually(remote, data)
		})
	}
}

// The folder of a changed file is deleted on the server, which the mount does
// not know. The file is sent to a new folder of the same name, or to the old one
// if that is back, with the first session ended.
func TestWriteBackFolderAgain(t *testing.T) {
	own, changed := []byte("own data"), []byte("changed")
	const name = "top/dir/film"
	for _, tc := range []struct {
		name     string
		folder   string // that is deleted
		begun    bool   // the upload has a session
		restart  bool   // the request is in the journal only
		restored bool
	}{
		{name: "changed", folder: "top/dir"},
		{name: "parent", folder: "top"},
		{name: "restart", folder: "top/dir", restart: true},
		{name: "session", folder: "top/dir", begun: true},
		{name: "session, restart", folder: "top", begun: true, restart: true},
		{name: "session, restored", folder: "top/dir", begun: true, restored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newWrapServer(t)
			s.put(name, 0, own)
			v, restart := mountOf(t, s, "")
			_, err := v.ReadFile(name)
			require.NoError(t, err)
			s.mu.Lock()
			old := s.at(tc.folder).Id
			switch {
			case tc.begun:
				s.failPart = func(int, int) bool { return true }
			case tc.restart:
				s.refuse = func(string) int { return http.StatusForbidden }
			default:
				s.trash(old)
			}
			s.mu.Unlock()
			require.NoError(t, v.WriteFile(name, changed, 0o600))
			if tc.begun || tc.restart {
				eventuallyQueued(t, v, func(q writeback.QueueInfo) bool { return q.Tries > 0 && !q.Uploading })
				if tc.restart {
					v.Shutdown()
				}
				s.mu.Lock()
				s.trash(old)
				s.failPart, s.refuse = nil, nil
				if tc.restored {
					s.sessions[s.order[0]].State, s.sessions[s.order[0]].lost = "aborted", true
					s.files[old].Status = "active"
				}
				s.mu.Unlock()
				if tc.restart {
					restart()
				}
			}
			s.eventually(name, changed)
			s.mu.Lock()
			defer s.mu.Unlock()
			assert.Equal(t, tc.restored, s.at(tc.folder).Id == old)
			wanted := []string{"completed"}
			if tc.begun {
				wanted = []string{"aborted", "completed"}
			}
			var states []string
			for _, id := range s.order {
				states = append(states, s.sessions[id].State)
			}
			assert.Equal(t, wanted, states)
			assert.NotContains(t, b3LogSink.String(), "was deleted on the server")
			assert.Equal(t, !tc.restored, strings.Contains(b3LogSink.String(), "was made again for this file"))
		})
	}
}

// The folder of a film that waits was deleted or moved away, and another one of the same name
// has a film of someone else. That one came later, although its time is older, so
// the film of the mount does not replace it.
func TestWriteBackFolderReplaced(t *testing.T) {
	for _, tc := range []struct {
		name           string
		stored, change bool   // the first upload has stored the film; it is longer after the restart
		moved          string // this folder is moved away, instead of the deletion
		renamed        bool   // where it is
		root           string // of the mount
		alone          bool   // nothing has its name afterwards
	}{
		{name: "session"},
		{name: "session, longer", change: true},
		{name: "stored, longer", stored: true, change: true},
		{name: "moved, longer", change: true, moved: "top/dir"},
		{name: "moved, stored, longer", stored: true, change: true, moved: "top/dir"},
		{name: "renamed, longer", change: true, moved: "top/dir", renamed: true},
		{name: "parent moved, longer", change: true, moved: "top"},
		{name: "parent renamed, longer", change: true, moved: "top", renamed: true},
		{name: "root moved, longer", change: true, moved: "top/dir", root: "top/dir"},
		{name: "moved, longer, nothing there", change: true, moved: "top/dir", alone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newWrapServer(t)
			s.put("top/dir", 0, nil)
			s.put("away", 0, nil)
			tried := make(chan struct{}, 1000)
			lost := func() bool { tried <- struct{}{}; return true }
			if tc.stored {
				s.loseDone = func(int) bool { return lost() }
			} else {
				s.failPart = func(int, int) bool { return lost() }
			}
			v, restart := mountOf(t, s, tc.root)
			name := "top/dir/film"
			if tc.root != "" {
				name = "film"
			}
			require.NoError(t, v.WriteFile(name, []byte("own data"), 0o600))
			<-tried
			v.Shutdown()
			s.mu.Lock()
			s.loseDone, s.failPart = nil, nil
			switch folder := s.at(cmp.Or(tc.moved, "top/dir")); {
			case tc.moved == "":
				s.trash(folder.Id)
			case tc.renamed:
				s.files[folder.Id].Name = "renamed"
			default:
				s.files[folder.Id].ParentId = s.at("away").Id
			}
			s.mu.Unlock()
			var other *api.FileInfo
			if !tc.alone {
				s.put("top/dir", 0, nil)
				s.mu.Lock()
				other = s.store(s.at("top/dir").Id, "film", time.Unix(1000, 0), []byte("other"))
				s.mu.Unlock()
			}
			if tc.change {
				require.NoError(t, filepath.WalkDir(filepath.Join(config.GetCacheDir(), "vfs"), func(path string, _ iofs.DirEntry, err error) error {
					if filepath.Base(path) == "film" {
						return os.WriteFile(path, []byte("own data, longer"), 0o600)
					}
					return err
				}))
			}
			if tc.alone {
				restart()
				s.eventually("top/dir/film", []byte("own data, longer"))
				return
			}
			eventuallyQueued(t, restart(), func(q writeback.QueueInfo) bool { return q.Held != "" })
			s.mu.Lock()
			defer s.mu.Unlock()
			assert.Equal(t, other.Id, s.at("top/dir/film").Id)
		})
	}
}

// The answer to the only creation is lost, and then the folder is deleted. The
// session of that request never gets a part, so the file is sent in another one.
func TestWriteBackFolderGoneAfterLostAnswer(t *testing.T) {
	for _, restored := range []bool{false, true} {
		t.Run(fmt.Sprintf("restored=%v", restored), func(t *testing.T) {
			s := newWrapServer(t)
			s.put("dir", 0, nil)
			s.loseNew = func(string) bool {
				s.loseNew = nil
				old := s.at("dir").Id
				s.trash(old)
				if restored {
					s.sessions[s.order[0]].State, s.sessions[s.order[0]].lost = "aborted", true
					s.files[old].Status = "active"
				}
				return true
			}
			v, _ := mountOf(t, s, "")
			require.NoError(t, v.WriteFile("dir/film", []byte("own data"), 0o600))
			s.eventually("dir/film", []byte("own data"))
			s.mu.Lock()
			defer s.mu.Unlock()
			assert.Len(t, s.order, 2)
			assert.Len(t, s.stored, 1)
		})
	}
}

// The root folder of a mount is deleted on the server. It is not made again
// while the mount runs, and the error names it.
func TestWriteBackRootGone(t *testing.T) {
	for _, file := range []string{"film", "dir/film"} {
		t.Run(file, func(t *testing.T) {
			s := newWrapServer(t)
			s.put("root/"+file, 0, []byte("own data"))
			v, restart := mountOf(t, s, "root")
			_, err := v.ReadFile(file)
			require.NoError(t, err)
			s.mu.Lock()
			s.trash(s.at("root").Id)
			s.mu.Unlock()
			require.NoError(t, v.WriteFile(file, []byte("changed"), 0o600))
			eventuallyQueued(t, v, func(q writeback.QueueInfo) bool { return q.Tries > 1 && !q.Uploading })
			require.Contains(t, b3LogSink.String(), `of this file was deleted on the server`)
			s.mu.Lock()
			assert.Nil(t, s.at("root"))
			assert.Empty(t, s.order)
			s.mu.Unlock()
			restart()
			s.eventually("root/"+file, []byte("changed"))
		})
	}
}

// The log of a mount names the file that was not sent and the reason, but no
// key, no channel and no query of an address.
func TestWriteBackErrorNamesFile(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	for reason, answer := range map[string]http.HandlerFunc{
		`/parts/1\": EOF`: func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "4711", r.URL.Query().Get("channelId"))
			panic(http.ErrAbortHandler)
		},
		closed.URL + `\": dial tcp`: func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, closed.URL+"/planted?token=planted#planted", http.StatusTemporaryRedirect)
		},
		"failed to parse Location header (hidden)": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "http://user:planted@[/?token=planted")
			w.WriteHeader(http.StatusTemporaryRedirect)
		},
		"503 (busy): busy": func(w http.ResponseWriter, r *http.Request) {
			apiErrorReply(w, http.StatusServiceUnavailable, "busy")
		},
	} {
		t.Run(reason, func(t *testing.T) {
			s := newWrapServer(t)
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/parts/") || !strings.HasPrefix(reason, "/parts") && !strings.HasPrefix(reason, "503") && strings.HasSuffix(r.URL.Path, "/uploads") {
					answer(w, r)
					return
				}
				s.ServeHTTP(w, r)
			}))
			t.Cleanup(front.Close)
			s.url = front.URL
			v, _ := mountOf(t, s, "")
			v.Fs().(*Fs).opt.ChannelID = 4711
			require.NoError(t, v.WriteFile("film", []byte("own data"), 0o600))
			eventuallyQueued(t, v, func(q writeback.QueueInfo) bool { return q.Tries > 0 && !q.Uploading })
			log := b3LogSink.String()
			assert.Regexp(t, `level=ERROR msg="vfs cache: failed to upload try #1, [^\n]*`+regexp.QuoteMeta(reason)+`[^\n]* object=film`, log)
			for _, secret := range []string{s.key, "4711", "planted"} {
				assert.NotContains(t, log, secret)
			}
		})
	}
}
