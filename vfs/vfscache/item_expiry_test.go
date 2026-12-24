package vfscache

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// changeMeta changes fields of the metadata on the disk.
func changeMeta(t *testing.T, osPath string, fields map[string]any) {
	body, err := os.ReadFile(osPath)
	require.NoError(t, err)
	info := map[string]any{}
	require.NoError(t, json.Unmarshal(body, &info))
	for key, value := range fields {
		if value == nil {
			delete(info, key)
		} else {
			info[key] = value
		}
	}
	body, err = json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(osPath, body, 0o600))
}

// untilUpload returns how long the only file in the queue still waits.
func untilUpload(t *testing.T, c *Cache) time.Duration {
	queue := c.writeback.Queue()
	require.Len(t, queue, 1)
	return time.Duration(queue[0].Expiry * float64(time.Second)).Round(time.Minute)
}

// The delay of --vfs-write-back counts from the last change of a file, however
// often rclone starts anew meanwhile and whatever the times of the file are.
func TestWriteBackDelayAcrossStarts(t *testing.T) {
	const long = 24 * time.Hour
	for _, test := range []struct {
		name    string
		changed time.Duration // when it was changed last, before now
		modTime time.Duration // what the program set the time of the file to
		fields  func(now time.Time) map[string]any
		mtime   time.Duration // of the data file, if it is not modTime
		want    time.Duration
	}{
		{name: "an hour ago", changed: time.Hour, modTime: time.Hour, want: long - time.Hour},
		{name: "time kept from an old file", changed: time.Hour, modTime: 10000 * time.Hour, want: long - time.Hour},
		{name: "time in the future", changed: time.Hour, modTime: -10000 * time.Hour, want: long - time.Hour},
		{name: "clock was ahead", changed: -10000 * time.Hour, modTime: -10000 * time.Hour, want: long},
		{name: "killed while writing", changed: 100 * time.Hour, modTime: 100 * time.Hour, mtime: 2 * time.Hour, want: long - 2*time.Hour},
		{name: "older rclone", modTime: 10000 * time.Hour, want: long - 3*time.Hour, fields: func(now time.Time) map[string]any {
			return map[string]any{"Changed": nil, "ATime": now.Add(-3 * time.Hour)}
		}},
		{name: "older rclone with the clock ahead", modTime: time.Hour, want: long, fields: func(now time.Time) map[string]any {
			return map[string]any{"Changed": nil, "ATime": now.Add(3000 * time.Hour)}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, long)
			item, _ := c.get("file")
			itemWrite(t, item, "contents")
			require.NoError(t, item.Close(nil))
			assert.Equal(t, long, untilUpload(t, c))

			image, now := killImage(t), time.Now()
			fields := map[string]any{"Changed": now.Add(-test.changed), "ATime": now, "ModTime": now.Add(-test.modTime)}
			if test.fields != nil {
				for key, value := range test.fields(now) {
					fields[key] = value
				}
			}
			var data, meta string
			withImage(t, c, image, func(c *Cache) { data, meta = c.toOSPath("file"), c.toOSPathMeta("file") })
			changeMeta(t, meta, fields)
			mtime := test.modTime
			if test.mtime != 0 {
				mtime = test.mtime
			}
			require.NoError(t, os.Chtimes(data, now.Add(-mtime), now.Add(-mtime)))

			for range 3 {
				withImage(t, c, image, func(c *Cache) {
					assert.Equal(t, test.want, untilUpload(t, c))
					// None of these is a change of the data.
					item, _ := c.get("file")
					require.NoError(t, item.Open(nil))
					require.NoError(t, item.Close(nil))
					assert.Equal(t, test.want, untilUpload(t, c))
					item.setModTime(now.Add(-test.modTime))
					require.NoError(t, c.Rename("file", "other", nil))
					require.NoError(t, c.Rename("other", "file", nil))
				})
			}
			body, err := os.ReadFile(meta)
			require.NoError(t, err)
			info := Info{}
			require.NoError(t, json.Unmarshal(body, &info))
			assert.WithinDuration(t, now.Add(test.want-long), info.Changed, time.Minute)

			withImage(t, c, image, func(c *Cache) {
				item, _ := c.get("file")
				itemWrite(t, item, "again")
				require.NoError(t, item.Close(nil))
				assert.Equal(t, long, untilUpload(t, c))
			})
			withImage(t, c, image, func(c *Cache) { assert.Equal(t, long, untilUpload(t, c)) })
		})
	}
}

// orderFs notes the order in which files are uploaded, and how many at once.
type orderFs struct {
	fs.Fs
	mu      sync.Mutex
	names   []string
	running int
	most    int
	fail    bool
}

func (f *orderFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	f.mu.Lock()
	f.names = append(f.names, src.Remote())
	f.running++
	f.most = max(f.most, f.running)
	fail := f.fail
	f.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	defer func() {
		f.mu.Lock()
		f.running--
		f.mu.Unlock()
	}()
	if fail {
		return nil, errors.New("no upload now")
	}
	return f.Fs.Put(ctx, in, src, options...)
}

// Files whose time has come while rclone did not run go out after the start,
// the oldest first, with no more uploads at once than usual.
func TestOverdueUploadsAfterStart(t *testing.T) {
	const long = time.Hour
	var f *orderFs
	_, c := newWrappedCache(t, func(remote fs.Fs) fs.Fs { f = &orderFs{Fs: remote}; return f }, long)
	names := []string{"h", "c", "a", "g", "b", "f", "d", "e", "young"} // the start finds them by name
	for _, name := range names {
		item, _ := c.get(name)
		itemWrite(t, item, name)
		require.NoError(t, item.Close(nil))
	}
	image := killImage(t)
	var metaRoot string
	withImage(t, c, image, func(c *Cache) { metaRoot = c.metaRoot })
	for i, name := range names[:8] {
		changeMeta(t, filepath.Join(metaRoot, name), map[string]any{"Changed": time.Now().Add(-long - time.Duration(100-i)*time.Minute)})
	}
	log := captureLog(t, slog.LevelInfo)
	ctx, ci := fs.AddConfig(context.Background())
	ci.Transfers, ci.Inplace = 1, true
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(image))
	defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
	for _, f.fail = range []bool{true, false} {
		f.names = nil
		func() {
			ctx, cancel := context.WithCancel(ctx)
			opt := *c.opt
			again, err := New(ctx, f, &opt, addVirtual)
			require.NoError(t, err)
			defer again.Wait()
			defer cancel()
			require.Eventually(t, func() bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				uploading, _ := again.writeback.Stats()
				return uploading == 0 && len(f.names) == 8
			}, 10*time.Second, time.Millisecond)
			assert.Equal(t, names[:8], f.names)
			assert.Equal(t, 1, f.most)
			if f.fail {
				for _, waiting := range again.writeback.Queue()[:8] {
					assert.InDelta(t, 300, waiting.Expiry, 10, waiting.Name) // the longest pause between two tries
				}
			} else {
				assert.Equal(t, long, untilUpload(t, again))
			}
		}()
	}
	assert.Equal(t, 2, log.count("9 files (13) are not uploaded yet, 8 of them are due now, the next one in 1h0m0s"))
	assert.Equal(t, 1, log.count("9 files (13) are not uploaded yet, they stay in the cache and are uploaded after the next start"))
	assert.Equal(t, 1, log.count("1 files (5) are not uploaded yet, they stay in the cache and are uploaded after the next start"))
}

// A file which rclone 1.76.1 or a kill cut off is sent as before, and the log
// names it.
func TestCutOffFileIsNamed(t *testing.T) {
	const message = "rclone stopped before this file was closed, so it can be incomplete"
	for _, test := range []struct {
		name   string
		fields map[string]any
		later  time.Duration // how much later than the metadata the last write was
		want   int
	}{
		{name: "closed", fields: map[string]any{}},
		{name: "closed, older rclone", fields: map[string]any{"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil}},
		{name: "cut off, older rclone", fields: map[string]any{"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil, "Rs": nil}, want: 1},
		{name: "cut off", fields: map[string]any{}, later: time.Second, want: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
			item, _ := c.get("file")
			itemWrite(t, item, "contents")
			require.NoError(t, item.Close(nil))
			image := killImage(t)
			var data, meta string
			withImage(t, c, image, func(c *Cache) { data, meta = c.toOSPath("file"), c.toOSPathMeta("file") })
			changeMeta(t, meta, test.fields)
			if test.later != 0 {
				fi, err := os.Stat(data)
				require.NoError(t, err)
				require.NoError(t, os.Chtimes(data, fi.ModTime().Add(test.later), fi.ModTime().Add(test.later)))
			}
			log := captureLog(t, slog.LevelInfo)
			for range 2 {
				withImage(t, c, image, func(c *Cache) { assert.NotNil(t, c.DirtyItem("file")) })
				assert.Equal(t, test.want, log.count(message), "once")
			}
		})
	}
}

// What another client stored while rclone did not run is not replaced by an
// older change that waited in the cache.
func TestNewerRemoteIsNotReplacedAfterStart(t *testing.T) {
	const long = time.Hour
	for _, test := range []struct {
		name  string
		base  bool          // the file was on the remote before
		other time.Duration // age of the version of the other client, 0 for none
		want  string
	}{
		{name: "new file", other: time.Minute, want: "other"},
		{name: "changed file", base: true, other: time.Minute, want: "other"},
		{name: "older version", base: true, other: 30 * time.Hour, want: "mine"},
		{name: "no other client", base: true, want: "mine"},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, long)
			now := time.Now()
			var o fs.Object
			if test.base {
				var err error
				r.WriteObject(context.Background(), "file", "base", now.Add(-100*time.Hour))
				o, err = c.fremote.NewObject(context.Background(), "file")
				require.NoError(t, err)
			}
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			require.NoError(t, item.Truncate(0))
			_, err := item.WriteAt([]byte("mine"), 0)
			require.NoError(t, err)
			require.NoError(t, item.Close(nil))
			image := killImage(t)
			var data, meta string
			withImage(t, c, image, func(c *Cache) { data, meta = c.toOSPath("file"), c.toOSPathMeta("file") })
			changeMeta(t, meta, map[string]any{"Changed": now.Add(-2 * long), "ModTime": now.Add(-2 * long)})
			require.NoError(t, os.Chtimes(data, now.Add(-2*long), now.Add(-2*long)))
			if test.other != 0 {
				r.WriteObject(context.Background(), "file", "other", now.Add(-test.other))
			}
			log := captureLog(t, slog.LevelError)
			for range 2 {
				withImage(t, c, image, func(c *Cache) {
					require.Eventually(t, func() bool {
						uploading, queued := c.writeback.Stats()
						queue := c.writeback.Queue()
						return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Tries > 0)
					}, 10*time.Second, time.Millisecond)
				})
				body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
				require.NoError(t, err)
				assert.Equal(t, test.want, string(body))
			}
			withImage(t, c, image, func(c *Cache) {
				assert.Equal(t, test.want == "other", c.InConflict("file"), "the changes are kept")
			})
			assert.Equal(t, test.want == "other", log.count("the remote has another file with this name (5, of ") == 3)
		})
	}
}
