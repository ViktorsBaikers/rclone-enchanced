package teldrive

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A folder which another client deleted and created again is resolved again.
func TestNewObjectOnStaleFolder(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "dir/sub/one")
	f := s.remote(ctx, "")
	old, err := f.NewObject(ctx, "dir/sub/one")
	require.NoError(t, err)
	s.mu.Lock()
	s.trash(s.child("", "dir").Id)
	s.mu.Unlock()
	_, err = f.NewObject(ctx, "dir/sub/one")
	require.Equal(t, fs.ErrorObjectNotFound, err)
	s.mu.Lock()
	s.add("dir/sub/one")
	s.mu.Unlock()
	found, err := f.NewObject(ctx, "dir/sub/one")
	require.NoError(t, err)
	assert.NotEqual(t, old.(*Object).id, found.(*Object).id)
}

// A lookup survives as many folder events as a listing does.
func TestLookupOutlastsNamespaceEvents(t *testing.T) {
	o := newUploadTestObject(t, http.NotFound)
	var waited time.Duration
	o.fs.listWait = func(_ context.Context, d time.Duration) bool { waited += d; return true }
	ctx, ci := fs.AddConfig(context.Background())
	ci.LowLevelRetries = 10
	calls := 0
	require.NoError(t, o.fs.retryNamespace(ctx, func() error {
		if calls++; calls < 10 {
			return dircache.ErrNamespaceChanged
		}
		return nil
	}))
	assert.Greater(t, waited, 2*time.Second)
	calls = -1000
	require.ErrorIs(t, o.fs.retryNamespace(ctx, func() error { calls++; return dircache.ErrNamespaceChanged }), dircache.ErrNamespaceChanged)
	assert.Equal(t, -990, calls)
}
