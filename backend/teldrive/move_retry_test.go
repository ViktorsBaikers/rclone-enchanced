package teldrive

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A VFS rename whose source-parent lookup is crossed by a folder event (the
// global epoch moves) retries the lookup and moves the file once.
func TestVFSRenameRetriesNamespaceChange(t *testing.T) {
	var armed atomic.Bool
	var rootLookups, moves atomic.Int32
	bump := make(chan struct{})
	bumped := make(chan struct{})
	f, requests := b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/move") {
			moves.Add(1)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		var files []api.FileInfo
		switch r.URL.Query().Get("parentId") {
		case "":
			if armed.Load() && rootLookups.Add(1) == 1 {
				bump <- struct{}{}
				<-bumped
			}
			files = []api.FileInfo{{Id: b3Left, Name: "left", Kind: "folder"}, {Id: b3Right, Name: "right", Kind: "folder"}}
		case b3Left:
			files = []api.FileInfo{{Id: b3Resource, ParentId: b3Left, Name: "a", Kind: "file", Size: 1, ModTime: time.Unix(1, 0)}}
		}
		if name := r.URL.Query().Get("name"); name != "" {
			files = func() []api.FileInfo {
				for _, file := range files {
					if file.Name == name {
						return []api.FileInfo{file}
					}
				}
				return nil
			}()
		}
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: files})
	})
	_, stream, applied := b3StartScopes(t, f, requests)
	f.listWait = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }

	opt := vfscommon.Opt
	opt.PollInterval = 0
	v := vfs.New(t.Context(), f, &opt)
	t.Cleanup(v.Shutdown)
	_, err := v.Stat("left/a")
	require.NoError(t, err)
	_, err = v.Stat("right")
	require.NoError(t, err)
	f.dirCache.FlushDir("left")
	b3AliasAbsent(t, f, "left", b3Left)

	armed.Store(true)
	go func() {
		<-bump
		stream.send(t, b3ServerData(11, "file.created", "33333333-3333-4333-8333-000000000011", "folder", b3Right, "x", `,"after":`+b3Location(b3Right, "x")))
		<-applied
		close(bumped)
	}()
	require.NoError(t, v.Rename("left/a", "right/a"))
	assert.EqualValues(t, 1, moves.Load())
	assert.EqualValues(t, 2, rootLookups.Load())
}
