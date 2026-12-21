package teldrive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	moveSrcDir = "11111111-1111-4111-8111-000000000001"
	moveDstDir = "11111111-1111-4111-8111-000000000002"
)

func apiErrorReply(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(api.ErrorEnvelope{Error: api.ErrorDetail{Code: code, Message: code}})
}

// moveFixture records PATCH names and move parents. collision makes the
// source name occupied in the destination, so moveTo renames before moving.
func moveFixture(t *testing.T, collision bool, failPatch, failMove func(n int) bool) (*Fs, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var calls []string
	var patches, moves int
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
			var page api.ReadMetadataResponse
			if collision {
				page.Files = []api.FileInfo{{Id: "other", Name: r.URL.Query().Get("name"), Kind: "file"}}
			}
			_ = json.NewEncoder(w).Encode(page)
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/files/file-id":
			var body api.UpdateFileInformation
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			calls = append(calls, "rename:"+body.Name)
			patches++
			if failPatch(patches) {
				apiErrorReply(w, http.StatusConflict, "rename_failed")
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/files/file-id/move":
			var body api.MoveFileRequest
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			calls = append(calls, "move:"+body.ParentId)
			moves++
			if failMove(moves) {
				apiErrorReply(w, http.StatusConflict, "move_failed")
				return
			}
			_, _ = io.WriteString(w, `{}`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	return o.fs, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), calls...)
	}
}

func never(int) bool  { return false }
func always(int) bool { return true }

func TestMoveToRollsBackAfterSecondStepFails(t *testing.T) {
	t.Run("rename then move", func(t *testing.T) {
		f, calls := moveFixture(t, true, never, always)
		err := f.moveTo(context.Background(), "file-id", "old", "new", moveSrcDir, moveDstDir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "move_failed")
		assert.NotContains(t, err.Error(), "rename_failed")
		assert.Equal(t, []string{"rename:new", "move:" + moveDstDir, "rename:old"}, calls())
	})
	t.Run("move then rename", func(t *testing.T) {
		f, calls := moveFixture(t, false, always, never)
		err := f.moveTo(context.Background(), "file-id", "old", "new", moveSrcDir, moveDstDir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "rename_failed")
		assert.NotContains(t, err.Error(), "move_failed")
		assert.Equal(t, []string{"move:" + moveDstDir, "rename:new", "move:" + moveSrcDir}, calls())
	})
}

func TestMoveToReportsRollbackFailure(t *testing.T) {
	t.Run("rename then move", func(t *testing.T) {
		f, calls := moveFixture(t, true, func(n int) bool { return n == 2 }, always)
		err := f.moveTo(context.Background(), "file-id", "old", "new", moveSrcDir, moveDstDir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "move_failed")
		assert.Contains(t, err.Error(), "rename_failed")
		assert.Equal(t, []string{"rename:new", "move:" + moveDstDir, "rename:old"}, calls())
	})
	t.Run("move then rename", func(t *testing.T) {
		f, calls := moveFixture(t, false, always, func(n int) bool { return n == 2 })
		err := f.moveTo(context.Background(), "file-id", "old", "new", moveSrcDir, moveDstDir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "rename_failed")
		assert.Contains(t, err.Error(), "move_failed")
		assert.Equal(t, []string{"move:" + moveDstDir, "rename:new", "move:" + moveSrcDir}, calls())
	})
}
