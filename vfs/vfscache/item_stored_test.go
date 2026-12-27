package vfscache

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noHashFs has no hashes, or only none of its files.
type noHashFs struct {
	fs.Fs
	types hash.Set
}

func (f noHashFs) Hashes() hash.Set { return f.types }

func (f noHashFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return noHashObject{o}, nil
}

type noHashObject struct{ fs.Object }

func (o noHashObject) Hash(context.Context, hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}

// A later version on the remote which has the contents of a waiting file is what an
// upload of it has stored before a kill. Without proof of that the file is held.
func TestUploadStoredBeforeKill(t *testing.T) {
	const mine = "mine"
	noHash := func(types hash.Set) func(fs.Fs) fs.Fs {
		return func(f fs.Fs) fs.Fs { return noHashFs{f, types} }
	}
	for _, test := range []struct {
		name   string
		remote string
		wrap   func(fs.Fs) fs.Fs
		isNew  bool // the file was not on the remote before
		held   bool // the start before has held it already
		stored bool
	}{
		{name: "same", remote: mine, stored: true},
		{name: "same, held before", remote: mine, held: true, stored: true},
		{name: "same, new file, held before", remote: mine, isNew: true, held: true, stored: true},
		{name: "changed since", remote: "MINE"},
		{name: "changed since, held before", remote: "MINE", held: true},
		{name: "other size", remote: "mine and more"},
		{name: "same, remote without hashes", remote: mine, wrap: noHash(hash.Set(hash.None))},
		{name: "same, file without a hash", remote: mine, wrap: noHash(hash.Supported())},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.wrap == nil {
				test.wrap = func(f fs.Fs) fs.Fs { return f }
			}
			r, c := newWrappedCache(t, test.wrap, time.Hour)
			now := time.Now()
			var o fs.Object
			if !test.isNew {
				var err error
				r.WriteObject(context.Background(), "file", "base", now.Add(-100*time.Hour))
				o, err = c.fremote.NewObject(context.Background(), "file")
				require.NoError(t, err)
			}
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			require.NoError(t, item.Truncate(0))
			_, err := item.WriteAt([]byte(mine), 0)
			require.NoError(t, err)
			require.NoError(t, item.Close(nil))
			image := killImage(t)
			var data, meta string
			withImage(t, c, image, func(c *Cache) { data, meta = c.toOSPath("file"), c.toOSPathMeta("file") })
			changed := now.Add(-2 * time.Hour)
			changeMeta(t, meta, map[string]any{"Changed": changed, "ModTime": changed, "Conflict": test.held})
			require.NoError(t, os.Chtimes(data, changed, changed))
			r.WriteObject(context.Background(), "file", test.remote, now.Add(-time.Minute))
			remote := filepath.Join(r.Fremote.Root(), "file")
			before, err := os.Stat(remote)
			require.NoError(t, err)

			log := captureLog(t, slog.LevelError)
			withImage(t, c, image, func(c *Cache) {
				require.Eventually(t, func() bool {
					uploading, queued := c.writeback.Stats()
					queue := c.writeback.Queue()
					return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Tries > 0 && !queue[0].Uploading)
				}, 10*time.Second, time.Millisecond)
				item, _ := c.get("file")
				assert.Equal(t, !test.stored, item.IsDirty())
				assert.Equal(t, !test.stored, c.InConflict("file"))
				body, err := os.ReadFile(data)
				require.NoError(t, err)
				assert.Equal(t, mine, string(body), "the changes are kept")
			})
			after, err := os.Stat(remote)
			require.NoError(t, err)
			assert.True(t, os.SameFile(before, after), "it was sent")
			body, err := os.ReadFile(remote)
			require.NoError(t, err)
			assert.Equal(t, test.remote, string(body))
			if test.stored {
				assert.WithinDuration(t, changed, after.ModTime(), time.Microsecond)
				assert.Zero(t, log.count("another file with this name"))
				withImage(t, c, image, func(c *Cache) {
					item, _ := c.get("file")
					assert.False(t, item.IsDirty(), "the next start sends it")
				})
			} else {
				assert.Equal(t, before.ModTime(), after.ModTime())
				assert.NotZero(t, log.count("another file with this name"))
			}
		})
	}
}

// hashHookFs runs hook before it tells the hash of a file.
type hashHookFs struct {
	fs.Fs
	hook func()
}

func (f *hashHookFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return hashHookObject{o, f}, nil
}

type hashHookObject struct {
	fs.Object
	f *hashHookFs
}

func (o hashHookObject) Hash(ctx context.Context, t hash.Type) (string, error) {
	if o.f.hook != nil {
		o.f.hook()
	}
	return o.Object.Hash(ctx, t)
}

// A change which comes while the file is compared with the version on the remote is
// not taken for uploaded.
func TestChangeWhileComparedWithRemote(t *testing.T) {
	f := &hashHookFs{}
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { f.Fs = inner; return f }, time.Hour)
	item, _ := c.get("file")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("mine"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	r.WriteObject(context.Background(), "file", "mine", time.Now().Add(time.Hour))
	item.mu.Lock()
	item.info.Conflict = true
	item.mu.Unlock()
	written := make(chan error, 1)
	f.hook = func() {
		f.hook = nil
		go func() {
			err := item.Open(nil)
			if err == nil {
				_, err = item.WriteAt([]byte("NEW"), 0)
				err = errors.Join(err, item.Close(nil))
			}
			written <- err
		}()
		require.Eventually(t, func() bool {
			item.mu.Lock()
			defer item.mu.Unlock()
			return item.admissionChanging
		}, 10*time.Second, time.Millisecond)
	}
	require.Error(t, item.store(context.Background(), nil))
	require.NoError(t, <-written)
	assert.True(t, item.IsDirty())
	require.NoError(t, item.store(context.Background(), nil))
	body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
	require.NoError(t, err)
	assert.Equal(t, "NEWe", string(body))
}
