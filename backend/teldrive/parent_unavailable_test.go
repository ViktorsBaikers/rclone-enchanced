package teldrive

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Only a transfer is over for good when its folder is gone. A folder creation
// or a move with the same answer fails alone.
func TestParentUnavailableFatalOnlyForUploads(t *testing.T) {
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"items":[]}`)
			return
		}
		apiErrorReply(w, http.StatusConflict, "upload_parent_unavailable")
	})
	ctx := context.Background()
	_, err := o.fs.CreateDir(ctx, moveSrcDir, "new")
	require.Error(t, err)
	assert.False(t, fserrors.IsFatalError(err), "mkdir")
	err = o.fs.moveFileToParent(ctx, "file-id", moveDstDir)
	require.Error(t, err)
	assert.False(t, fserrors.IsFatalError(err), "move")
	_, err = o.fs.Put(ctx, strings.NewReader("x"), object.NewStaticObjectInfo("x", time.Now(), 1, true, nil, nil))
	require.Error(t, err)
	assert.True(t, fserrors.IsFatalError(err), "upload: %v", err)
}
