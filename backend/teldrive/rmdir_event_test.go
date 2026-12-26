package teldrive

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs/config/configmap"
)

// An event that arrives while Rmdir waits for the lookup of another folder
// does not fail it. The folder is checked once and removed once.
func TestRmdirCrossedByEvent(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var checks, removals atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.URL.Path == "/api/v1/me":
			_, _ = w.Write([]byte(`{"userId":1}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/files/"+b3Left:
			removals.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path != "/api/v1/files":
			apiErrorReply(w, http.StatusNotFound, "not_found")
		case q.Get("name") == "other":
			close(entered)
			<-release
			_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{folderRow(b3Right, "", "other")}})
		case q.Get("name") == "empty":
			_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{folderRow(b3Left, "", "empty")}})
		default:
			if q.Get("parentId") == b3Left {
				checks.Add(1)
			}
			_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{}})
		}
	}))
	t.Cleanup(server.Close)
	created, err := NewFs(t.Context(), "rmdir", "", configmap.Simple{"api_host": server.URL, "api_key": b3Key})
	require.NoError(t, err)
	f := created.(*Fs)
	f.listWait = noWait
	_, err = f.dirCache.RootID(t.Context(), false)
	require.NoError(t, err)

	looked, removed := make(chan struct{}), make(chan error, 1)
	go func() {
		defer close(looked)
		_, _ = f.dirCache.FindDir(t.Context(), "other", false)
	}()
	<-entered
	go func() { removed <- f.Rmdir(t.Context(), "empty") }()
	time.Sleep(100 * time.Millisecond) // for Rmdir to wait
	f.dirCache.InvalidateNamespace(nil)
	close(release)
	<-looked
	require.NoError(t, <-removed)
	require.EqualValues(t, 1, checks.Load())
	require.EqualValues(t, 1, removals.Load())
}
