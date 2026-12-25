package vfscache

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lateCancelFs stores a file although its upload is canceled meanwhile, if stores is
// set, and returns the object of it with the error of the context.
type lateCancelFs struct {
	fs.Fs
	stores bool
	begun  chan struct{}
}

func (f *lateCancelFs) CheckUploadAdmission(context.Context, fs.Object, string) (bool, error) {
	return false, nil
}

type objectWithID struct {
	fs.Object
	id string
}

func (o objectWithID) ID() string { return o.id }

func (f *lateCancelFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	o, err := f.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	close(f.begun)
	<-ctx.Done()
	if !f.stores {
		return objectWithID{o, ""}, ctx.Err()
	}
	return objectWithID{o, "stored"}, ctx.Err()
}

// A rename cancels the upload of a file and then moves the object which the VFS
// layer knows. That has to be the one which the canceled upload has stored.
func TestCanceledUploadThatWasStored(t *testing.T) {
	for _, stores := range []bool{true, false} {
		f := &lateCancelFs{stores: stores, begun: make(chan struct{})}
		_, c := newWrappedCache(t, func(remote fs.Fs) fs.Fs { f.Fs = remote; return f }, time.Millisecond)
		item, _ := c.get("f")
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("new"), 0)
		require.NoError(t, err)
		var stored []string
		require.NoError(t, item.Close(func(o fs.Object) { stored = append(stored, o.(fs.IDer).ID()) }))
		<-f.begun
		pause := c.PauseUploads("f")
		if stores {
			assert.Equal(t, []string{"stored"}, stored)
		} else {
			assert.Empty(t, stored)
		}
		assert.True(t, item.IsDirty())
		c.writeback.Remove(item.writeBackID)
		pause.Resume()
	}
}

// slowCancelFs takes a while to end a canceled upload.
type slowCancelFs struct {
	fs.Fs
	begun chan struct{}
}

func (f *slowCancelFs) Put(ctx context.Context, _ io.Reader, _ fs.ObjectInfo, _ ...fs.OpenOption) (fs.Object, error) {
	f.begun <- struct{}{}
	<-ctx.Done()
	time.Sleep(time.Second)
	return nil, ctx.Err()
}

// The rename of a folder waits once for its uploads, not for one after the other.
func TestPauseCancelsAllUploadsAtOnce(t *testing.T) {
	const files = 4
	f := &slowCancelFs{begun: make(chan struct{})}
	_, c := newWrappedCache(t, func(remote fs.Fs) fs.Fs { f.Fs = remote; return f }, time.Millisecond)
	var items []*Item
	for i := range files {
		item, _ := c.get(fmt.Sprintf("dir/%d", i))
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("new"), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
		items = append(items, item)
	}
	for range files {
		<-f.begun
	}
	start := time.Now()
	pause := c.PauseDirUploads("dir")
	assert.Less(t, time.Since(start), 2*time.Second)
	for _, item := range items {
		assert.True(t, item.IsDirty())
		c.writeback.Remove(item.writeBackID)
	}
	pause.Resume()
}
