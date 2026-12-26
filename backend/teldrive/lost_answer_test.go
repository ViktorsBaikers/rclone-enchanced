package teldrive

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loseAnswer puts a proxy before s which applies the first request that
// matches and answers it with status.
func (s *moveServer) loseAnswer(method, part string, status int) {
	done := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = strings.TrimSuffix(r.URL.Path, "/purge")
		if done || r.Method != method || !strings.Contains(r.URL.Path, part) {
			s.ServeHTTP(w, r)
			return
		}
		done = true
		s.ServeHTTP(httptest.NewRecorder(), r)
		apiErrorReply(w, status, "unavailable")
	}))
	s.t.Cleanup(server.Close)
	s.url = server.URL
}

// A folder whose creation was answered too late, or which another client
// created at the same moment, is used.
func TestMkdirAfterLostAnswer(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "top/one")
	s.loseAnswer(http.MethodPost, "/folders", http.StatusServiceUnavailable)
	f := s.remote(ctx, "")
	require.NoError(t, f.Mkdir(ctx, "top/new"))
	id, ok := f.dirCache.Get("top/new")
	require.True(t, ok)
	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Equal(t, "new", s.files[id].Name)
}

// A file which has the name of the new folder is still an error.
func TestMkdirOverFile(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "top/one")
	f := s.remote(ctx, "")
	top, err := f.dirCache.FindDir(ctx, "top", false)
	require.NoError(t, err)
	_, err = f.CreateDir(ctx, top, "one")
	require.Error(t, err)
}

// Deleting something that is gone after an attempt which may have reached the
// server is a success. If no attempt can have reached it, it is not.
func TestDeleteAfterLostAnswer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		ok     bool
	}{
		{"unknown", http.StatusBadGateway, true},
		{"refused", http.StatusTooManyRequests, false},
	} {
		for what, remove := range map[string]func(context.Context, *Fs, fs.Object) error{
			"remove": func(ctx context.Context, _ *Fs, o fs.Object) error { return o.Remove(ctx) },
			"purge":  func(ctx context.Context, f *Fs, _ fs.Object) error { return f.Purge(ctx, "top") },
			"purge command": func(ctx context.Context, f *Fs, o fs.Object) error {
				return f.purgeFile(ctx, o.(*Object).id)
			},
		} {
			t.Run(what+"/"+tc.name, func(t *testing.T) {
				ctx := moveContext(t)
				s := newMoveServer(t, "top/one")
				s.loseAnswer(http.MethodDelete, "/files/", tc.status)
				f := s.remote(ctx, "")
				o, err := f.NewObject(ctx, "top/one")
				require.NoError(t, err)
				err = remove(ctx, f, o)
				if tc.ok {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, fs.ErrorObjectNotFound)
				}
			})
		}
	}
	t.Run("missing from the start", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "top/one")
		f := s.remote(ctx, "")
		o, err := f.NewObject(ctx, "top/one")
		require.NoError(t, err)
		require.NoError(t, o.Remove(ctx))
		require.ErrorIs(t, o.Remove(ctx), fs.ErrorObjectNotFound)
	})
}

// A restore which was applied without an answer reports the active file.
func TestRestoreAfterLostAnswer(t *testing.T) {
	const id = "11111111-1111-4111-8111-00000000000a"
	status, posts := "trashed", 0
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			posts++
			if status == "active" {
				apiErrorReply(w, http.StatusNotFound, "not_found")
				return
			}
			status = "active"
			apiErrorReply(w, http.StatusBadGateway, "unavailable")
			return
		}
		_ = json.NewEncoder(w).Encode(api.FileInfo{Id: id, Name: "a", Status: status})
	})
	file, err := o.fs.restoreFile(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, id, file.Id)
	assert.Equal(t, 2, posts)
	_, err = o.fs.restoreFile(context.Background(), id)
	require.ErrorIs(t, err, fs.ErrorObjectNotFound, "not in the trash from the start")
}
