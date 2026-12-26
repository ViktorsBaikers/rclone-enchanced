package teldrive

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The large stream of a mount without a command run has no scope. Its error
// names no file and asks for no command either.
func TestMountStreamWithoutScopeNeutralText(t *testing.T) {
	o := newUploadTestObject(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{}})
	})
	ctx, ci := fs.AddConfig(context.Background())
	ci.CommandRunID = 0
	src := object.NewStaticObjectInfo("d/b", time.Now(), -1, true, nil, nil)
	for _, mount := range []bool{false, true} {
		if mount {
			ctx = fs.WithMountStream(ctx)
		}
		admission, err := o.fs.selectUploadAdmission(ctx, "upload", src, "d/b", "d/b", [32]byte{})
		require.NoError(t, err)
		require.Nil(t, admission.scope)
		message := admission.held(ctx, errAdmissionUnresolved).Error()
		assert.Equal(t, !mount, strings.Contains(message, "d/b"), message)
		assert.Equal(t, !mount, strings.Contains(message, "command"), message)
	}
}
