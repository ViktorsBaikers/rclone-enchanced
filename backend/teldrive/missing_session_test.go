package teldrive

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/vfs"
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
			for _, journal := range []bool{false, true} {
				name := tc.name + map[int]string{0: "/one stream", 4: "/parallel"}[streams] + map[bool]string{true: "/journal"}[journal]
				t.Run(name, func(t *testing.T) {
					ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
					fs.GetConfig(ctx).MultiThreadStreams, fs.GetConfig(ctx).MultiThreadCutoff = streams, 1
					if journal {
						ctx = fs.WithUploadAdmissionStore(ctx, &reformattingJournal{b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}}})
					}
					f := s.plain(ctx, "", false)
					move := func() error {
						transfer := operations.Move
						if journal { // a mount keeps its copy
							transfer = operations.Copy
						}
						_, err := transfer(ctx, f, nil, "film", c.object(ctx))
						return err
					}
					s.loseDone = func(int) bool { return true }
					require.Error(t, move())
					require.Len(t, s.stored, 1)
					s.loseDone = nil
					parts := s.requested("PUT ")
					tc.remove(s, c)
					err := move()
					assert.Len(t, s.order, tc.sent)
					_, statErr := os.Stat(c.name)
					if !tc.ok {
						var conflict interface{ UploadConflict() bool }
						require.ErrorAs(t, err, &conflict)
						require.NoError(t, statErr, "the source is gone")
						assert.Equal(t, parts, s.requested("PUT "))
						assert.Equal(t, s.stored[1], s.at("film").Id)
						return
					}
					require.NoError(t, err)
					assert.Equal(t, journal, statErr == nil, "%v", statErr)
					assert.Equal(t, parts*tc.sent, s.requested("PUT "))
					assert.Len(t, s.stored, 2)
					requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
				})
			}
		}
	}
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
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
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
			ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
			f := s.plain(ctx, "", false)
			c.interrupted(ctx, s, f)
			s.sessions[s.order[0]].State, s.onMissing = "missing", answer
			require.Error(t, c.upload(ctx, f))
			assert.Len(t, s.order, 1)
			assert.Empty(t, s.stored)
		})
	}
	t.Run("parts", func(t *testing.T) {
		ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
		f := s.plain(ctx, "", false)
		c.interrupted(ctx, s, f)
		s.failGet = "parts missing"
		require.Error(t, c.upload(ctx, f))
		assert.Len(t, s.order, 1)
	})
}

// The next pass of a command also sends the file again.
func TestRetryPassAfterMissingSession(t *testing.T) {
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
	f, src := s.plain(ctx, "", false), c.object(ctx).Fs().(fs.Fs)
	s.loseDone = func(int) bool { return true }
	require.Error(t, retryPass(ctx, f, src))
	s.loseDone = nil
	delete(s.files, s.stored[0])
	require.NoError(t, retryPass(ctx, f, src))
	requireWrapped(ctx, t, f, map[string][]byte{"source": c.data})
}

// The write-back of a mount sends the file in the end, although its journal
// names a session that is missing.
func TestWriteBackAfterMissingSession(t *testing.T) {
	cacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
	s := newWrapServer(t)
	mount := func(ctx context.Context) *vfs.VFS {
		opt := vfscommon.Opt
		opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(20*time.Millisecond)
		return vfs.New(ctx, s.plain(ctx, "", false), &opt)
	}
	lost := make(chan struct{})
	s.loseDone = func(int) bool {
		delete(s.files, s.stored[0])
		s.loseDone = nil
		close(lost)
		return true
	}
	v := mount(wrapContext(t))
	data := bytes.Repeat([]byte("film"), tdhash.BlockSize/4)
	fh, err := v.OpenFile("film", os.O_CREATE|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fh.Write(slices.Clone(data))
	require.NoError(t, err)
	require.NoError(t, fh.Close())
	<-lost
	v.Shutdown()
	v = mount(wrapContext(t)) // rclone starts again
	defer v.Shutdown()
	assert.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		file := s.at("film")
		return file != nil && bytes.Equal(s.content[file.Id], data)
	}, 20*time.Second, 20*time.Millisecond)
}
