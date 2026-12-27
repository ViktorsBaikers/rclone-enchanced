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
	"github.com/rclone/rclone/fstest"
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

// compareHookFs runs hooks in the comparison with the remote: hashed after it has told
// the hash of a file, looked after it has looked for one, and setTime instead of
// setting the time of one.
type compareHookFs struct {
	fs.Fs
	hashed, looked func()
	setTime        func() error
}

func (f *compareHookFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if f.looked != nil {
		f.looked()
	}
	if err != nil {
		return nil, err
	}
	sum, err := o.Hash(context.Background(), hash.MD5)
	return compareHookObject{o, f, sum}, err
}

// compareHookObject has its hash from the listing, like one of TelDrive.
type compareHookObject struct {
	fs.Object
	f   *compareHookFs
	md5 string
}

func (o compareHookObject) Hash(ctx context.Context, t hash.Type) (string, error) {
	if o.f.hashed != nil {
		o.f.hashed()
	}
	return o.md5, nil
}

func (o compareHookObject) SetModTime(ctx context.Context, t time.Time) error {
	if o.f.setTime != nil {
		return o.f.setTime()
	}
	return o.Object.SetModTime(ctx, t)
}

// newHeldItem returns a waiting file with the contents "mine", and remote with this
// name and another time on the remote.
func newHeldItem(t *testing.T, remote string) (r *fstest.Run, f *compareHookFs, item *Item) {
	f = &compareHookFs{}
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { f.Fs = inner; return f }, time.Hour)
	item, _ = c.get("file")
	require.NoError(t, rewriteItem(item, "mine"))
	r.WriteObject(context.Background(), "file", remote, time.Now().Add(time.Hour))
	holdItem(item)
	return r, f, item
}

func rewriteItem(item *Item, contents string) error {
	if err := item.Open(nil); err != nil {
		return err
	}
	_, err := item.WriteAt([]byte(contents), 0)
	return errors.Join(err, item.Close(nil))
}

func holdItem(item *Item) {
	item.mu.Lock()
	defer item.mu.Unlock()
	item.info.Conflict = true
}

func remoteFile(t *testing.T, r *fstest.Run) (contents string, modTime time.Time) {
	name := filepath.Join(r.Fremote.Root(), "file")
	body, err := os.ReadFile(name)
	require.NoError(t, err)
	fi, err := os.Stat(name)
	require.NoError(t, err)
	return string(body), fi.ModTime()
}

// A change which comes while the file is compared with the version on the remote is
// not taken for uploaded, and that version stays as it is until the next upload.
func TestChangeWhileComparedWithRemote(t *testing.T) {
	for _, when := range []string{"hashed", "looked up again"} {
		t.Run(when, func(t *testing.T) {
			r, f, item := newHeldItem(t, "mine")
			_, before := remoteFile(t, r)
			written := make(chan error, 1)
			change := func() {
				f.hashed, f.looked = nil, nil
				go func() { written <- rewriteItem(item, "NEW") }()
				require.Eventually(t, func() bool {
					item.mu.Lock()
					defer item.mu.Unlock()
					return item.admissionChanging
				}, 10*time.Second, time.Millisecond)
			}
			f.hashed = change
			if when != "hashed" {
				f.hashed = func() { f.hashed, f.looked = nil, change }
			}
			require.Error(t, item.store(context.Background(), nil))
			_, after := remoteFile(t, r)
			assert.Equal(t, before, after)
			require.NoError(t, <-written)
			assert.True(t, item.IsDirty())
			require.NoError(t, item.store(context.Background(), nil))
			body, _ := remoteFile(t, r)
			assert.Equal(t, "NEWe", body)
		})
	}
}

// What was on the remote before the file was hashed says nothing about what is there
// afterwards.
func TestRemoteChangesWhileCompared(t *testing.T) {
	for _, act := range []string{"deleted", "replaced"} {
		t.Run(act, func(t *testing.T) {
			r, f, item := newHeldItem(t, "mine")
			modTime, err := item.GetModTime()
			require.NoError(t, err)
			name := filepath.Join(r.Fremote.Root(), "file")
			require.NoError(t, os.Chtimes(name, modTime, modTime))
			f.hashed = func() {
				f.hashed = nil
				require.NoError(t, os.Remove(name))
				if act == "replaced" {
					r.WriteObject(context.Background(), "file", "MINE", modTime)
				}
			}
			require.Error(t, item.store(context.Background(), nil))
			assert.True(t, item.IsDirty())
			err = item.store(context.Background(), nil)
			body, _ := remoteFile(t, r)
			if act == "deleted" {
				require.NoError(t, err)
				assert.Equal(t, "mine", body)
				assert.False(t, item.IsDirty())
			} else {
				require.ErrorIs(t, err, nameTakenError{})
				assert.Equal(t, "MINE", body)
				assert.True(t, item.IsDirty())
			}
		})
	}
}

// What is remembered of a comparison is over when the file changes.
func TestComparisonAfterChange(t *testing.T) {
	t.Run("same now", func(t *testing.T) {
		r, _, item := newHeldItem(t, "MINE")
		require.ErrorIs(t, item.store(context.Background(), nil), nameTakenError{})
		require.NoError(t, rewriteItem(item, "MINE"))
		holdItem(item)
		require.NoError(t, item.store(context.Background(), nil))
		assert.False(t, item.IsDirty())
		body, _ := remoteFile(t, r)
		assert.Equal(t, "MINE", body)
	})
	t.Run("other now", func(t *testing.T) {
		r, f, item := newHeldItem(t, "mine")
		f.setTime = func() error { return errors.New("no time") }
		require.ErrorContains(t, item.store(context.Background(), nil), "no time")
		assert.True(t, item.IsDirty())
		hashed := item.hashed
		item.hashed = "remembered"
		require.ErrorIs(t, item.store(context.Background(), nil), nameTakenError{}, "read all of it again")
		item.hashed = hashed
		f.setTime = nil
		require.NoError(t, rewriteItem(item, "MINE"))
		holdItem(item)
		require.ErrorIs(t, item.store(context.Background(), nil), nameTakenError{})
		assert.True(t, item.IsDirty())
		body, _ := remoteFile(t, r)
		assert.Equal(t, "mine", body)
	})
}
