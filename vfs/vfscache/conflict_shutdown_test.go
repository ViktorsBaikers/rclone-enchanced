package vfscache

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type lateConflictFs struct {
	fs.Fs
	asked, gate chan struct{}
}

func (f lateConflictFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	close(f.asked)
	<-f.gate
	return nil, committedConflict{}
}

// The next cache in the same directory owns the metadata by then.
func TestConflictAfterShutdownIsNotSaved(t *testing.T) {
	r, old := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	late := lateConflictFs{r.Fremote, make(chan struct{}), make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := New(ctx, late, old.opt, addVirtual)
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(nil))
	_, err = item.WriteAt([]byte("first"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	stored := make(chan error, 1)
	go func() { stored <- item.store(ctx, nil) }()
	<-late.asked
	cancel()
	c.Wait()
	next, err := New(context.Background(), r.Fremote, old.opt, addVirtual)
	require.NoError(t, err)
	changed, _ := next.get("f")
	require.NoError(t, changed.Open(nil))
	_, err = changed.WriteAt([]byte("second change"), 0)
	require.NoError(t, err)
	require.NoError(t, changed.Close(nil))
	meta, err := os.ReadFile(next.toOSPathMeta("f"))
	require.NoError(t, err)
	close(late.gate)
	require.Error(t, <-stored)
	after, err := os.ReadFile(next.toOSPathMeta("f"))
	require.NoError(t, err)
	assert.Equal(t, string(meta), string(after))
}
