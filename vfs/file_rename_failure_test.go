package vfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A file which is only in the cache and cannot be renamed there keeps its old
// name in the mount and on the remote.
func TestRenameCacheFailureKeepsOldName(t *testing.T) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(time.Hour)
	r, v := newTestVFSOpt(t, &opt)
	writeString(t, v, "old", "data")
	blocks := filepath.Join(v.cache.Stats()["path"].(string), "new", "blocks")
	require.NoError(t, os.MkdirAll(blocks, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(blocks, "file"), nil, 0o600))
	require.Error(t, v.Rename("old", "new"))

	node, err := v.Stat("old")
	require.NoError(t, err)
	assert.Equal(t, "old", node.Path())
	_, err = v.Stat("new")
	require.ErrorIs(t, err, ENOENT)
	got, err := v.ReadFile("old")
	require.NoError(t, err)
	assert.Equal(t, "data", string(got))
	_, err = r.Fremote.NewObject(context.Background(), "new")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	require.NoError(t, v.Remove("old")) // the cleanup would wait for its upload
}

// The same if the remote refuses the move.
func TestRenameRemoteFailureKeepsOldName(t *testing.T) {
	r := fstest.NewRun(t)
	r.WriteObject(context.Background(), "old", "data", time.Now())
	features := *r.Fremote.Features()
	features.Move = func(context.Context, fs.Object, string) (fs.Object, error) { return nil, errors.New("refused") }
	features.Copy = nil
	v := New(context.Background(), &refusingFs{r.Fremote, &features}, nil)
	defer cleanupVFS(t, v)
	require.ErrorContains(t, v.Rename("old", "new"), "refused")
	node, err := v.Stat("old")
	require.NoError(t, err)
	assert.Equal(t, "old", node.Path())
	assert.Equal(t, "old", node.Name())
}

type refusingFs struct {
	fs.Fs
	features *fs.Features
}

func (f *refusingFs) Features() *fs.Features { return f.features }
