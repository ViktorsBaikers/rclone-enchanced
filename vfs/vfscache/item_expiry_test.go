package vfscache

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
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
					item.setModTime(now.Add(-test.modTime), nil)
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
		{name: "cut off, older rclone", fields: map[string]any{"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil, "Unclosed": nil, "Rs": nil}},
		{name: "killed after the close", fields: map[string]any{}, later: time.Second},
		{name: "power cut after a sync", fields: map[string]any{"Boot": "earlier"}, later: time.Second, want: 1},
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
		older bool          // the cache is from rclone 1.76.1
		other time.Duration // age of the version of the other client, 0 for none
		want  string
	}{
		{name: "new file, older rclone", older: true, other: time.Minute, want: "other"},
		{name: "changed file, older rclone", base: true, older: true, other: time.Minute, want: "other"},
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
			if test.older {
				changeMeta(t, meta, map[string]any{"Changed": nil, "ATime": now.Add(-2 * long), "SourceEnd": nil, "Boot": nil, "Run": nil, "UploadGeneration": nil})
			}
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
						return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Tries > 0 && !queue[0].Uploading)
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

// startOlderRclone does what rclone 1.76.1 does with a changed file when it starts:
// it opens the file and closes it again, which gets the missing parts from the remote.
func startOlderRclone(t *testing.T, data, meta, remote string) {
	body, err := os.ReadFile(meta)
	require.NoError(t, err)
	var info Info
	require.NoError(t, json.Unmarshal(body, &info))
	fd, err := os.OpenFile(data, os.O_RDWR, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, fd.Close()) }()
	fi, err := fd.Stat()
	require.NoError(t, err)
	info.Size = fi.Size()
	if old, err := os.ReadFile(remote); err == nil {
		if info.Fingerprint == "" {
			fi, err := os.Stat(remote)
			require.NoError(t, err)
			info.Fingerprint = fmt.Sprintf("%d,%v", len(old), fi.ModTime().UTC())
		}
		for r := (ranges.Range{Size: min(int64(len(old)), info.Size)}); !r.IsEmpty(); {
			var part ranges.Range
			var present bool
			part, r, present = info.Rs.Find(r)
			if !present {
				_, err = fd.WriteAt(old[part.Pos:part.End()], part.Pos)
				require.NoError(t, err)
			}
			info.Rs.Insert(part)
		}
	}
	body, err = json.Marshal(map[string]any{"ModTime": info.ModTime, "ATime": time.Now(), "Size": info.Size, "Rs": info.Rs, "Fingerprint": info.Fingerprint, "Dirty": true})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(meta, body, 0o600))
	require.NoError(t, os.Chtimes(data, info.ModTime, info.ModTime))
}

// A file whose copy was cut off by a stop is not sent if it has holes, or if the
// remote still has the version before it, until it was written again.
func TestCutOffFileIsNotSent(t *testing.T) {
	const size = 1 << 20
	legacyFields := map[string]any{"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil, "Unclosed": nil, "UploadGeneration": nil}
	letter := func(s string) func(item *Item) error {
		return func(item *Item) error {
			_, err := item.WriteAt(bytes.Repeat([]byte(s), size/2), 0)
			return err
		}
	}
	half := letter("N")
	sized := func(item *Item) error { return errors.Join(item.Truncate(size), half(item)) }
	for _, test := range []struct {
		name     string
		base     bool // the file was on the remote before
		baseSize int  // if it is not size
		older    bool // cut off by rclone 1.76.1
		closed   bool
		reboot   bool
		synced   bool          // before the power cut
		later    time.Duration // from the last change of the file to that of another, which can be after a second start of the machine
		zfs      bool          // the holes tell nothing
		write    func(item *Item) error
		sent     bool
		holes    bool
		start    string
		starts   int // how often rclone 1.76.1 was started afterwards
	}{
		{name: "new", write: half},
		{name: "new, older rclone", older: true, write: half},
		{name: "new, closed", closed: true, write: half, sent: true},
		{name: "new, older rclone, closed", older: true, closed: true, write: half, sent: true},
		{name: "new with a hole", write: sized, holes: true},
		{name: "new with a hole, older rclone", older: true, write: sized, holes: true},
		{name: "new with a hole, closed", closed: true, write: sized, sent: true},
		{name: "new with a hole, closed, power cut", closed: true, reboot: true, write: sized, holes: true},
		{name: "new with a hole, closed, older rclone", older: true, closed: true, write: sized, sent: true},
		{name: "new with a hole, closed, older rclone, power cut", older: true, closed: true, reboot: true, write: sized, holes: true},
		{name: "sparse and synced, power cut", closed: true, reboot: true, synced: true, write: sized, sent: true},
		{name: "with a hole on ZFS, power cut", closed: true, reboot: true, zfs: true, write: sized, sent: true},
		{name: "new with a hole, power cut, another changed much later", closed: true, reboot: true, later: time.Hour, write: sized, holes: true},
		{name: "new with a hole, older rclone, power cut, another changed much later", older: true, closed: true, reboot: true, later: time.Hour, write: sized, holes: true},
		{name: "new, closed, power cut", closed: true, reboot: true, write: half, sent: true},
		{name: "over another", base: true, write: half},
		{name: "over another, older rclone", base: true, older: true, write: half},
		{name: "over another, closed", base: true, closed: true, write: half, sent: true},
		{name: "over another, older rclone, closed", base: true, older: true, closed: true, write: half, sent: true},
		{name: "over another with a hole", base: true, write: sized, holes: true},
		{name: "older rclone fetched the start of the other", base: true, older: true, closed: true, write: letter("O"), start: "O"},
		{name: "new, older rclone started again", older: true, write: half, starts: 1},
		{name: "new, older rclone started five times", older: true, write: half, starts: 5},
		{name: "new with a hole, older rclone started again", older: true, write: sized, holes: true, starts: 1},
		{name: "new, older rclone, closed, started again", older: true, closed: true, write: half, sent: true, starts: 1},
		{name: "new with a hole, closed, older rclone started again", older: true, closed: true, write: sized, sent: true, starts: 1},
		{name: "over another, older rclone started again", base: true, older: true, write: half, start: "O", starts: 1},
		{name: "over another, older rclone, closed, started again", base: true, older: true, closed: true, write: half, sent: true, starts: 1},
		{name: "over a shorter one, older rclone", base: true, baseSize: size / 4, older: true, write: half},
		{name: "over a shorter one, older rclone started again", base: true, baseSize: size / 4, older: true, write: half, start: "ON", starts: 1},
		{name: "over a shorter one, older rclone, closed, started again", base: true, baseSize: size / 4, older: true, closed: true, write: half, sent: true, starts: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			legacy := maps.Clone(legacyFields)
			if test.holes && runtime.GOOS != "linux" {
				t.Skip("nothing is known of the holes")
			}
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 10*time.Millisecond)
			var o fs.Object
			if test.base {
				var err error
				r.WriteObject(context.Background(), "file", strings.Repeat("O", cmp.Or(test.baseSize, size)), time.Now().Add(-100*time.Hour))
				o, err = c.fremote.NewObject(context.Background(), "file")
				require.NoError(t, err)
			}
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			require.NoError(t, item.Truncate(0))
			require.NoError(t, test.write(item))
			if test.closed {
				c.writeback.Suspend()
				require.NoError(t, item.Close(nil))
			}
			if test.synced {
				require.NoError(t, item.Sync())
			}
			if test.later > 0 {
				require.NoError(t, os.WriteFile(filepath.Join(c.root, "a"), []byte("x"), 0o600)) // which the start keeps aside
			}
			image := killImage(t)
			root, err := filepath.Rel(config.GetCacheDir(), c.root)
			require.NoError(t, err)
			metaRoot, err := filepath.Rel(config.GetCacheDir(), c.metaRoot)
			require.NoError(t, err)
			if test.holes || test.synced || test.zfs || test.later > 0 {
				// The image is a copy without holes.
				require.NoError(t, os.Truncate(filepath.Join(image, root, "file"), size/2))
				require.NoError(t, os.Truncate(filepath.Join(image, root, "file"), size))
			}
			letters := cmp.Or(test.start, "N")
			start := strings.Repeat(letters[:1], size/4) + strings.Repeat(letters[len(letters)-1:], size/4)
			if test.older {
				if !test.closed {
					// It is from the first write.
					legacy["ModTime"], legacy["ATime"], legacy["Rs"], legacy["Size"] = time.Now().Add(-time.Hour), time.Now().Add(-time.Hour), nil, 0
				}
				changeMeta(t, filepath.Join(image, metaRoot, "file"), legacy)
			}
			if test.reboot {
				before := time.Now().Add(-10000 * time.Hour) // the machine started later
				require.NoError(t, os.Chtimes(filepath.Join(image, root, "file"), before, before))
				fields := map[string]any{"ModTime": before}
				if !test.older {
					fields["Boot"] = "earlier"
				}
				changeMeta(t, filepath.Join(image, metaRoot, "file"), fields)
				real := changeTime
				defer func() { changeTime = real }()
				changeTime = func(fi os.FileInfo) time.Time {
					if fi.Name() == "a" {
						return before.Add(test.later)
					}
					return before
				}
			}
			for range test.starts {
				startOlderRclone(t, filepath.Join(image, root, "file"), filepath.Join(image, metaRoot, "file"), filepath.Join(r.Fremote.Root(), "file"))
			}
			remote := func() string {
				body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
				if os.IsNotExist(err) {
					return ""
				}
				require.NoError(t, err)
				return string(body)
			}
			before := remote()
			if test.zfs {
				real := knowsHoles
				defer func() { knowsHoles = real }()
				knowsHoles = func(*os.File) bool { return false }
			}
			// The first start is too short for an upload, but a program reads the file.
			first := captureLog(t, fs.SlogLevelNotice)
			c.opt.WriteBack = fs.Duration(time.Hour)
			withImage(t, c, image, func(c *Cache) {
				item, _ := c.get("file")
				require.NoError(t, item.Open(o))
				_, err := item.ReadAt(make([]byte, 1), 0)
				require.NoError(t, err)
				require.NoError(t, item.Close(nil))
				item.mu.Lock()
				defer item.mu.Unlock()
				if test.later == 0 {
					require.NoError(t, item._save()) // as after a change of the fingerprint
				}
			})
			if test.reboot && runtime.GOOS == "linux" {
				assert.Equal(t, map[bool]int{true: 1}[test.zfs], first.count("does not tell which data a power cut has cost"))
			}
			c.opt.WriteBack = fs.Duration(10 * time.Millisecond)
			log := captureLog(t, fs.SlogLevelNotice)
			for i := range 2 {
				withImage(t, c, image, func(c *Cache) {
					require.Eventually(t, func() bool {
						uploading, queued := c.writeback.Stats()
						queue := c.writeback.Queue()
						return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Tries > 0 && !queue[0].Uploading)
					}, 10*time.Second, time.Millisecond)
					if test.sent {
						assert.Equal(t, start, remote()[:size/2])
						return
					}
					assert.Equal(t, before, remote())
					assert.Equal(t, i+1, log.count("stopped before this file was written in full, so it is not uploaded"))
					if test.holes {
						assert.Equal(t, i+1, log.count("bytes 524288 to 1048575 are missing"))
					}
					// What is there can be read, and what the machine can have lost is no zeros.
					item, _ := c.get("file")
					require.NoError(t, item.Open(nil))
					buf := make([]byte, size)
					n, err := item.ReadAt(buf[:size/2], 0)
					require.NoError(t, err)
					assert.Equal(t, start, string(buf[:n]))
					if test.holes {
						_, err = item.ReadAt(buf[:4096], size/2+4096)
						if test.older || test.reboot {
							assert.ErrorIs(t, err, errCutOff)
						} else {
							assert.NoError(t, err)
							assert.Equal(t, make([]byte, 4096), buf[:4096])
						}
					}
					require.NoError(t, item.Close(nil))
				})
				data, err := os.ReadFile(filepath.Join(image, root, "file"))
				require.NoError(t, err)
				assert.Equal(t, start, string(data[:size/2]))
			}
			if test.sent {
				return
			}
			assert.Positive(t, log.count("1 of them are not complete and wait for a new copy), 1 of them are due now"))
			assert.Equal(t, 2, log.count("1 of them are not complete and wait for a new copy), they stay in the cache and the others are uploaded after the next start"))
			assert.Zero(t, log.count("its remote source is missing"))
			if strings.HasPrefix(test.start, "O") { // so a program that goes on with it makes a mix
				withImage(t, c, image, func(c *Cache) {
					item, _ := c.get("file")
					require.NoError(t, item.Open(nil))
					_, err := item.WriteAt(bytes.Repeat([]byte("N"), 2*minFilled), item.info.Size)
					require.NoError(t, err)
					require.NoError(t, item.Close(nil))
					assert.NotEmpty(t, item.cutOffReason())
				})
			}
			withImage(t, c, image, func(c *Cache) {
				item, _ := c.get("file")
				require.NoError(t, item.Open(nil))
				require.NoError(t, item.Truncate(0))
				_, err := item.WriteAt([]byte("copied again"), 0)
				require.NoError(t, err)
				require.NoError(t, item.Close(nil))
				require.Eventually(t, func() bool { return remote() == "copied again" }, 10*time.Second, time.Millisecond)
			})
		})
	}
}

// A file that was cut off is sent once a program has completed it: it is longer than
// it was, was cut to nothing and written, or its missing parts are there. A tag is
// written into a part of a film too, so other writes leave the good version alone.
func TestCutOffFileIsReleased(t *testing.T) {
	const size = 2 << 20
	write := func(s string, pos, n int) func(item *Item) error {
		return func(item *Item) error {
			_, err := item.WriteAt(bytes.Repeat([]byte(s), n), int64(pos))
			return err
		}
	}
	cut := func(to int64) func(item *Item) error { return func(item *Item) error { return item.Truncate(to) } }
	both := func(steps ...func(item *Item) error) func(item *Item) error {
		return func(item *Item) (err error) {
			for _, step := range steps {
				err = errors.Join(err, step(item))
			}
			return err
		}
	}
	part := write("N", 0, size/2)
	hole := both(cut(size), part)
	var pieces []func(item *Item) error
	for pos := size / 2; pos < size; pos += size / 8 {
		pieces = append(pieces, both(write("N", pos, size/16), write("N", pos+size/16, size/16)))
	}
	reserved := both(write("\x00", 0, 2*size), write("N", 0, size/2)) // as by aria2
	for _, test := range []struct {
		name  string
		first func(item *Item) error // until the stop
		steps []func(item *Item) error
		kill  bool // rclone after each of them, before it closes the file
		sent  string
	}{
		{name: "tag at the start", first: part, steps: []func(item *Item) error{write("T", 0, 200)}},
		{name: "tag at the end", first: part, steps: []func(item *Item) error{write("T", size/2-128, 128), write("U", size/2-128, 128)}},
		{name: "tag, killed", first: part, steps: []func(item *Item) error{write("T", 0, 200), write("U", 0, 200)}, kill: true},
		{name: "tag appended", first: part, steps: []func(item *Item) error{write("T", size/2, 128)}},
		{name: "tag appended with the size first", first: part, steps: []func(item *Item) error{both(cut(size/2+128), write("T", size/2, 128))}},
		{name: "resumed, less than 1 MiB", first: part, steps: []func(item *Item) error{write("N", size/2, size/2-1)}},
		{name: "resumed in pieces", first: part, steps: pieces, sent: "resumed"},
		{name: "end cut and written", first: part, steps: []func(item *Item) error{cut(size/2 - 128), write("T", size/2-128, 128)}},
		{name: "resumed", first: part, steps: []func(item *Item) error{write("N", size/2, size/2)}, sent: "resumed"},
		{name: "resumed, killed", first: part, steps: []func(item *Item) error{write("N", size/2, size/2)}, kill: true, sent: "resumed"},
		{name: "resumed after a tag", first: part, steps: []func(item *Item) error{write("N", 0, 200), write("N", size/2, size/2)}, sent: "resumed"},
		{name: "made longer", first: part, steps: []func(item *Item) error{cut(2 * size), write("T", 0, 200)}},
		{name: "made longer and resumed in part", first: part, steps: []func(item *Item) error{both(cut(4*size), write("N", size/2, 2*size))}},
		{name: "made longer and resumed", first: part, steps: []func(item *Item) error{both(cut(2*size), write("N", size/2, size)), write("N", size*3/2, size/2)}, sent: "zeros"},
		{name: "end written first", first: part, steps: []func(item *Item) error{write("N", 2*size-128, 128)}},
		{name: "end written first, resumed", first: part, steps: []func(item *Item) error{both(write("N", 2*size-128, 128), write("N", size/2, size*3/2-128))}, sent: "zeros"},
		{name: "zeros appended", first: part, steps: []func(item *Item) error{write("\x00", size/2, size*3/2), write("T", 0, 200)}},
		{name: "zeros appended and written", first: part, steps: []func(item *Item) error{both(write("\x00", size/2, size*3/2), write("N", size/2, size*3/2))}, sent: "zeros"},
		{name: "cut to nothing and made longer", first: part, steps: []func(item *Item) error{both(cut(0), cut(2*size)), write("N", 0, size)}},
		{name: "cut to nothing, made longer and written", first: part, steps: []func(item *Item) error{both(cut(0), cut(2*size), write("N", 0, 2*size))}, sent: "zeros"},
		{name: "saved in place", first: part, steps: []func(item *Item) error{both(cut(0), write("N", 0, 5))}, sent: "short"},
		{name: "saved in place, killed", first: part, steps: []func(item *Item) error{both(cut(0), write("N", 0, 5))}, kill: true, sent: "short"},
		{name: "cut, later written", first: part, steps: []func(item *Item) error{cut(0), write("N", 0, 5)}, sent: "short"},
		{name: "cut only", first: part, steps: []func(item *Item) error{cut(0)}},
		{name: "part of the hole", first: hole, steps: []func(item *Item) error{write("N", size/2, size/4)}},
		{name: "longer with the hole", first: hole, steps: []func(item *Item) error{write("N", size, 1)}},
		{name: "hole", first: hole, steps: []func(item *Item) error{write("N", size/2, size/4), write("N", size*3/4, size/4)}, sent: "resumed"},
		{name: "hole, killed", first: hole, steps: []func(item *Item) error{write("N", size/2, size/4), write("N", size*3/4, size/4)}, kill: true, sent: "resumed"},
		{name: "zeros", first: reserved, steps: []func(item *Item) error{both(write("N", size/2, size/2), write("N", size, size))}, sent: "zeros"},
		{name: "zeros, killed", first: reserved, steps: []func(item *Item) error{both(write("N", size/2, size/2), write("N", size, size))}, kill: true, sent: "zeros"},
		{name: "tag in zeros", first: reserved, steps: []func(item *Item) error{write("T", size, 4096)}},
		{name: "zeros again", first: reserved, steps: []func(item *Item) error{write("\x00", 0, 2*size)}},
		{name: "cut, had a hole", first: hole, steps: []func(item *Item) error{cut(0)}},
		{name: "hole cut off", first: hole, steps: []func(item *Item) error{cut(size / 2)}},
		{name: "hole cut off, killed", first: hole, steps: []func(item *Item) error{cut(size / 2), write("T", 0, 200)}, kill: true},
		{name: "hole written, end cut", first: hole, steps: []func(item *Item) error{both(write("N", size/2, size), cut(size))}, sent: "resumed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			hasHole := strings.Contains(test.name, "hole")
			if hasHole && runtime.GOOS != "linux" {
				t.Skip("nothing is known of the holes")
			}
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
			old := strings.Repeat("O", size)
			r.WriteObject(context.Background(), "file", old, time.Now().Add(-100*time.Hour))
			o, err := c.fremote.NewObject(context.Background(), "file")
			require.NoError(t, err)
			remote := func() string {
				body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
				require.NoError(t, err)
				return string(body)
			}
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			require.NoError(t, item.Truncate(0))
			require.NoError(t, test.first(item))
			data, err := filepath.Rel(config.GetCacheDir(), c.toOSPath("file"))
			require.NoError(t, err)
			image := killImage(t)
			if hasHole { // the image is a copy without it
				require.NoError(t, os.Truncate(filepath.Join(image, data), size/2))
				require.NoError(t, os.Truncate(filepath.Join(image, data), size))
			}
			log := captureLog(t, fs.SlogLevelNotice)
			for _, step := range test.steps {
				withImage(t, c, image, func(c *Cache) {
					item, _ := c.get("file")
					require.NoError(t, item.Open(o))
					require.NoError(t, step(item))
					item.Flush()
					if test.kill {
						image = killImage(t)
					}
					require.NoError(t, item.Close(nil))
				})
			}
			withImage(t, c, image, func(c *Cache) {
				queue := c.Queue()["queue"].([]writeback.QueueInfo) // before the upload is due
				require.Len(t, queue, 1)
				assert.Equal(t, test.sent == "", queue[0].Held != "", queue[0].Held)
			})
			released := log.count("but a program has gone on with it or written it again, so it is uploaded")
			if test.sent == "" {
				assert.Zero(t, released)
				assert.Equal(t, len(test.steps), log.count("what a program has written now does not show that it is complete, so it is still not uploaded"))
			} else {
				assert.Equal(t, 1, released)
			}
			c.opt.WriteBack = 0
			withImage(t, c, image, func(c *Cache) {
				require.Eventually(t, func() bool {
					uploading, queued := c.writeback.Stats()
					queue := c.writeback.Queue()
					return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Held != "")
				}, 10*time.Second, time.Millisecond)
			})
			want := map[string]string{"": old, "resumed": strings.Repeat("N", size), "zeros": strings.Repeat("N", 2*size), "short": "NNNNN"}[test.sent]
			assert.True(t, want == remote(), "%d bytes, %.5q", len(remote()), remote())
		})
	}
}

// A program like a torrent client reads parts that it has not written yet. They are
// zeros, also if only rclone was started again, so that it can go on. After a start
// of the machine they can be parts that it had written, so reading them fails.
func TestMissingPartsOfCutOffFile(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("nothing is known of the holes")
	}
	const size = 1 << 20
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
	item, _ := c.get("file")
	require.NoError(t, item.Open(nil))
	require.NoError(t, item.Truncate(size))
	_, err := item.WriteAt(bytes.Repeat([]byte("N"), size/2), 0)
	require.NoError(t, err)
	data, err := filepath.Rel(config.GetCacheDir(), c.toOSPath("file"))
	require.NoError(t, err)
	meta, err := filepath.Rel(config.GetCacheDir(), c.toOSPathMeta("file"))
	require.NoError(t, err)
	buf := make([]byte, 4096)
	_, err = item.ReadAt(buf, size/2)
	require.NoError(t, err)
	image := killImage(t)
	require.NoError(t, os.Truncate(filepath.Join(image, data), size/2)) // the image is a copy without holes
	require.NoError(t, os.Truncate(filepath.Join(image, data), size))
	for i, reboot := range []bool{false, false, true, false} {
		if reboot {
			changeMeta(t, filepath.Join(image, meta), map[string]any{"Boot": "earlier"})
		}
		withImage(t, c, image, func(c *Cache) {
			item, _ := c.get("file")
			require.NoError(t, item.Open(nil))
			_, err := item.ReadAt(buf, size/2)
			if i < 2 {
				assert.NoError(t, err, "start %d", i)
				assert.Equal(t, make([]byte, len(buf)), buf)
			} else {
				assert.ErrorIs(t, err, errCutOff, "start %d", i)
			}
			require.NoError(t, item.Close(nil))
		})
	}
	c.opt.WriteBack = 0
	withImage(t, c, image, func(c *Cache) {
		item, _ := c.get("file")
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt(bytes.Repeat([]byte("N"), size/2), size/2)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
		require.Eventually(t, func() bool {
			body, _ := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
			return string(body) == strings.Repeat("N", size)
		}, 10*time.Second, time.Millisecond)
	})
}

// Of a file whose data was all lost rclone 1.76.1 leaves the same as of an empty
// one, so an empty file is only sent under a new name.
func TestEmptyFileOfOlderRclone(t *testing.T) {
	for _, base := range []bool{false, true} {
		t.Run(fmt.Sprintf("over another %v", base), func(t *testing.T) {
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 10*time.Millisecond)
			var o fs.Object
			remote := filepath.Join(r.Fremote.Root(), "file")
			if base {
				var err error
				r.WriteObject(context.Background(), "file", "the only good version", time.Now().Add(-100*time.Hour))
				o, err = c.fremote.NewObject(context.Background(), "file")
				require.NoError(t, err)
			}
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			require.NoError(t, item.Truncate(0))
			require.NoError(t, item.Dirty())
			c.writeback.Suspend()
			require.NoError(t, item.Close(nil))
			image := killImage(t)
			data, err := filepath.Rel(config.GetCacheDir(), c.toOSPath("file"))
			require.NoError(t, err)
			meta, err := filepath.Rel(config.GetCacheDir(), c.toOSPathMeta("file"))
			require.NoError(t, err)
			changeMeta(t, filepath.Join(image, meta), map[string]any{"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil, "Unclosed": nil, "UploadGeneration": nil})
			startOlderRclone(t, filepath.Join(image, data), filepath.Join(image, meta), remote)
			log := captureLog(t, slog.LevelError)
			withImage(t, c, image, func(c *Cache) {
				require.Eventually(t, func() bool {
					uploading, queued := c.writeback.Stats()
					return uploading+queued == 0
				}, 10*time.Second, time.Millisecond)
			})
			got, err := os.ReadFile(remote)
			require.NoError(t, err)
			if base {
				assert.Equal(t, "the only good version", string(got))
				assert.Equal(t, 1, log.count("stopped before this file was written in full, so it is not uploaded"))
			} else {
				assert.Empty(t, got)
			}
		})
	}
}

// A program knows that its file is closed before the handle is gone, and a reader
// closes nothing.
func TestClosedFileIsNotCutOff(t *testing.T) {
	for _, base := range []bool{false, true} {
		for _, test := range []struct {
			name  string
			steps func(t *testing.T, item *Item, write func())
			sent  bool
		}{
			{"closed", func(t *testing.T, item *Item, write func()) { write(); item.Flush() }, true},
			{"closed twice", func(t *testing.T, item *Item, write func()) { write(); item.Flush(); write(); item.Flush() }, true},
			{"written after a close", func(t *testing.T, item *Item, write func()) { write(); item.Flush(); write() }, false},
			{"written after a sync", func(t *testing.T, item *Item, write func()) { write(); require.NoError(t, item.Sync()); write() }, false},
			{"synced", func(t *testing.T, item *Item, write func()) { write(); require.NoError(t, item.Sync()) }, true},
		} {
			for _, reboot := range []bool{false, true} {
				if reboot && test.name != "synced" {
					continue // what follows the last sync can be lost
				}
				t.Run(fmt.Sprintf("%s/over another %v/power cut %v", test.name, base, reboot), func(t *testing.T) {
					r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 10*time.Millisecond)
					var o fs.Object
					if base {
						var err error
						r.WriteObject(context.Background(), "file", strings.Repeat("O", 500), time.Now().Add(-100*time.Hour))
						o, err = c.fremote.NewObject(context.Background(), "file")
						require.NoError(t, err)
					}
					item, _ := c.get("file")
					require.NoError(t, item.Open(o))
					require.NoError(t, item.Truncate(0))
					n := 0
					test.steps(t, item, func() {
						for range 20 {
							_, err := item.WriteAt([]byte("new "), int64(n))
							require.NoError(t, err)
							n += 4
						}
					})
					image := killImage(t)
					root, err := filepath.Rel(config.GetCacheDir(), c.toOSPathMeta("file"))
					require.NoError(t, err)
					if reboot {
						body, err := os.ReadFile(filepath.Join(image, root))
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(filepath.Join(image, root), bytes.ReplaceAll(body, []byte(bootID()), []byte("earlier")), 0o600))
					}
					withImage(t, c, image, func(c *Cache) {
						require.Eventually(t, func() bool {
							uploading, queued := c.writeback.Stats()
							return uploading+queued == 0
						}, 10*time.Second, time.Millisecond)
					})
					body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
					if !os.IsNotExist(err) {
						require.NoError(t, err)
					}
					assert.Equal(t, test.sent, string(body) == strings.Repeat("new ", n/4), "%q", body)
					if !test.sent {
						assert.Equal(t, base, len(body) == 500)
					}
				})
			}
		}
	}
}

// Wherever a kill comes while a program writes a file anew, the remote gets all of
// the new contents or keeps the version it has, and never gets an empty file. Once
// the program knows that the file is closed, it is sent.
func TestKillWhileWritingAnew(t *testing.T) {
	const oldest, unsent, body = "on the remote", "closed, but not sent yet", "all of the new contents"
	for _, test := range []struct {
		name   string
		before func(t *testing.T, c *Cache, item *Item) // of the file on the remote
		sent   []string                                 // what the remote can have besides
	}{
		{"new", nil, []string{""}},
		{"not cached", func(t *testing.T, c *Cache, item *Item) {}, nil},
		{"edited", func(t *testing.T, c *Cache, item *Item) {
			_, err := item.WriteAt([]byte("ON"), 0)
			require.NoError(t, err)
		}, []string{"ON the remote"}},
		{"replaced", func(t *testing.T, c *Cache, item *Item) {
			require.NoError(t, item.Truncate(0))
			_, err := item.WriteAt([]byte(unsent), 0)
			require.NoError(t, err)
		}, []string{unsent}},
		{"cut off", func(t *testing.T, c *Cache, item *Item) {
			require.NoError(t, item.Truncate(0))
			_, err := item.WriteAt([]byte("part"), 0)
			require.NoError(t, err)
			item.info.CutOff = true
		}, nil},
		{"cut off when empty", func(t *testing.T, c *Cache, item *Item) {
			require.NoError(t, item.Truncate(0))
			item.info.CutOff = true
		}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			var o fs.Object
			item, _ := c.get("file")
			if test.before != nil {
				r.WriteObject(context.Background(), "file", oldest, time.Now().Add(-time.Hour))
				var err error
				o, err = c.fremote.NewObject(context.Background(), "file")
				require.NoError(t, err)
				require.NoError(t, item.Open(o))
				test.before(t, c, item)
				cutOff := item.info.CutOff
				require.NoError(t, item.Close(nil))
				item.info.CutOff = cutOff
				if item.info.Dirty {
					require.NoError(t, item._save())
				}
			}
			type state struct {
				image  string
				closed bool
			}
			var images []state
			closed := false
			previous := fsync
			defer func() { fsync = previous }()
			fsync = func(f *os.File) error {
				images = append(images, state{killImage(t), closed})
				return previous(f)
			}
			require.NoError(t, item.Open(o))
			item.mu.Lock()
			begin, err := item._beginWrite()
			require.NoError(t, err)
			images = append(images, state{killImage(t), closed})
			require.NoError(t, item._finishWrite(begin, false))
			item.mu.Unlock()
			require.NoError(t, item.Truncate(0))
			_, err = item.WriteAt([]byte(body), 0)
			require.NoError(t, err)
			item.Flush()
			closed = true
			images = append(images, state{killImage(t), closed})
			require.NoError(t, item.Close(nil))
			fsync = previous
			images = append(images, state{killImage(t), closed})

			c.opt.WriteBack = 0
			for i, s := range images {
				remote := filepath.Join(r.Fremote.Root(), "file")
				if test.before != nil {
					r.WriteObject(context.Background(), "file", oldest, time.Now().Add(-time.Hour))
				}
				withImage(t, c, s.image, func(c *Cache) {
					require.Eventually(t, func() bool {
						uploading, queued := c.writeback.Stats()
						return uploading+queued == 0
					}, 10*time.Second, time.Millisecond)
				})
				got, err := os.ReadFile(remote)
				if !os.IsNotExist(err) {
					require.NoError(t, err)
				}
				if s.closed {
					assert.Equal(t, body, string(got), "kill %d of %d, after the close", i+1, len(images))
				} else {
					assert.Contains(t, append([]string{oldest, body}, test.sent...), string(got), "kill %d of %d", i+1, len(images))
				}
				if test.before == nil {
					assert.False(t, err == nil && len(got) == 0, "kill %d of %d: an empty file", i+1, len(images))
					_ = os.Remove(remote)
				}
			}
		})
	}
}

// An edit in place that was cut off would leave a mix on the remote, so it is held
// until a program has written the file again.
func TestCutOffEditIsNotSent(t *testing.T) {
	const old = "the old version of the file"
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 10*time.Millisecond)
	r.WriteObject(context.Background(), "file", old, time.Now().Add(-100*time.Hour))
	o, err := c.fremote.NewObject(context.Background(), "file")
	require.NoError(t, err)
	remote := func() string {
		body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
		require.NoError(t, err)
		return string(body)
	}
	item, _ := c.get("file")
	require.NoError(t, item.Open(o))
	_, err = item.WriteAt([]byte("NEW"), 4)
	require.NoError(t, err)
	image := killImage(t)
	log := captureLog(t, slog.LevelError)
	for i := range 3 {
		withImage(t, c, image, func(c *Cache) {
			held := func() bool {
				queue := c.writeback.Queue()
				return len(queue) == 1 && queue[0].Tries > 0
			}
			require.Eventually(t, held, 10*time.Second, time.Millisecond)
			assert.Equal(t, i+1, log.count("(27, the remote keeps the version before it): copy it again"))
			assert.Equal(t, i+1, log.count("a program was changing it in place, so its size does not show whether it is complete"))
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			buf := make([]byte, len(old))
			_, err := item.ReadAt(buf, 0)
			require.NoError(t, err)
			assert.Equal(t, "the NEW version of the file", string(buf), "the rest comes from the remote")
			// A program that changes nothing does not finish the edit.
			item.setModTime(time.Now(), nil)
			require.NoError(t, item.Sync())
			item.Flush()
			require.NoError(t, item.Close(nil))
			time.Sleep(20 * time.Millisecond)
			assert.Equal(t, old, remote())
		})
	}
	// Nor does one that changes some of it, as nobody knows what is still missing.
	for _, test := range []struct {
		text string
		pos  int64
		cut  bool
		grow int64
		want string
	}{
		{text: "TAG", pos: 0, want: old},
		{text: "TAG", pos: 0, want: old},
		{grow: 2 * minFilled, want: old},
		{cut: true, want: old},
		{text: "copied again", cut: true, want: "copied again"},
	} {
		withImage(t, c, image, func(c *Cache) {
			item, _ := c.get("file")
			require.NoError(t, item.Open(o))
			if test.cut {
				require.NoError(t, item.Truncate(0))
			}
			if test.grow > 0 {
				require.NoError(t, item.Truncate(test.grow))
			}
			if test.text != "" {
				_, err := item.WriteAt([]byte(test.text), test.pos)
				require.NoError(t, err)
			}
			item.Flush()
			killed := killImage(t)
			require.NoError(t, item.Close(nil))
			withImage(t, c, killed, func(c *Cache) {
				item, _ := c.get("file")
				assert.Equal(t, test.want == old, item.cutOffReason() != "")
			})
			if test.want == old {
				time.Sleep(50 * time.Millisecond)
				assert.NotEmpty(t, item.cutOffReason())
			}
			require.Eventually(t, func() bool { return remote() == test.want }, 10*time.Second, time.Millisecond)
		})
	}
}

// Other versions of rclone do not know what marks a file as cut off, but it is still
// known after they were used in between.
func TestCutOffFileAfterOtherVersions(t *testing.T) {
	const old = "the old version of the file"
	beforeCutOff := func(t *testing.T, data, meta, remote string) { // a version which has Boot, but not CutOff
		body, err := os.ReadFile(meta)
		require.NoError(t, err)
		var info Info
		require.NoError(t, json.Unmarshal(body, &info))
		rs := info.Rs.Intersection(ranges.Range{Size: info.Size})
		changeMeta(t, meta, map[string]any{"Changed": nil, "Unclosed": nil, "CutOff": nil, "Legacy": nil, "Rs": rs})
	}
	for _, between := range []struct {
		name  string
		start func(t *testing.T, data, meta, remote string)
	}{{"1.76.1", startOlderRclone}, {"without CutOff", beforeCutOff}} {
		for _, test := range []struct {
			name string
			base bool
			held bool // it is known to be cut off already
			sent string
			edit func(item *Item) error
		}{
			{name: "new", edit: func(item *Item) error { return nil }},
			{name: "new, held", held: true, edit: func(item *Item) error { return nil }},
			{name: "over another", base: true, edit: func(item *Item) error { return item.Truncate(0) }},
			{name: "over another, held", base: true, held: true, edit: func(item *Item) error { return item.Truncate(0) }},
			{name: "in place", base: true, edit: func(item *Item) error { return nil }},
			{name: "in place, held", base: true, held: true, edit: func(item *Item) error { return nil }},
			{name: "closed", base: true, sent: "NEWNEWNEW", edit: func(item *Item) error { return item.Truncate(0) }},
			{name: "new, closed", sent: "NEWNEWNEW", edit: func(item *Item) error { return nil }},
		} {
			t.Run(between.name+"/"+test.name, func(t *testing.T) {
				r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
				remote := filepath.Join(r.Fremote.Root(), "file")
				var o fs.Object
				if test.base {
					var err error
					r.WriteObject(context.Background(), "file", old, time.Now().Add(-100*time.Hour))
					o, err = c.fremote.NewObject(context.Background(), "file")
					require.NoError(t, err)
				}
				item, _ := c.get("file")
				require.NoError(t, item.Open(o))
				require.NoError(t, test.edit(item))
				for i := range int64(3) {
					_, err := item.WriteAt([]byte("NEW"), i*3)
					require.NoError(t, err)
				}
				if test.sent != "" {
					require.NoError(t, item.Close(nil))
				}
				image := killImage(t)
				if test.held {
					withImage(t, c, image, func(c *Cache) {})
				}
				data, err := filepath.Rel(config.GetCacheDir(), c.toOSPath("file"))
				require.NoError(t, err)
				meta, err := filepath.Rel(config.GetCacheDir(), c.toOSPathMeta("file"))
				require.NoError(t, err)
				for range 2 {
					between.start(t, filepath.Join(image, data), filepath.Join(image, meta), remote)
				}
				c.opt.WriteBack = 0
				for range 2 {
					withImage(t, c, image, func(c *Cache) {
						require.Eventually(t, func() bool {
							uploading, queued := c.writeback.Stats()
							queue := c.writeback.Queue()
							return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Tries > 0 && !queue[0].Uploading)
						}, 10*time.Second, time.Millisecond)
						assert.Equal(t, test.sent == "", c.DirtyItem("file") != nil)
					})
				}
				got, err := os.ReadFile(remote)
				if !os.IsNotExist(err) {
					require.NoError(t, err)
				}
				want := test.sent
				if want == "" && test.base {
					want = old
				}
				assert.Equal(t, want, string(got))
			})
		}
	}
}

// What rclone 1.76.1 had changed of a file, when it was stopped before the close, is
// sent with the rest from the remote, as nothing tells it from a finished change. The
// log names it once.
func TestCutOffEditIsCompleted(t *testing.T) {
	const size = 1 << 20
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 10*time.Millisecond)
	r.WriteObject(context.Background(), "file", strings.Repeat("O", size), time.Now().Add(-100*time.Hour))
	o, err := c.fremote.NewObject(context.Background(), "file")
	require.NoError(t, err)
	item, _ := c.get("file")
	require.NoError(t, item.Open(o))
	_, err = item.WriteAt([]byte("NN"), size/2)
	require.NoError(t, err)
	image := killImage(t)
	root, err := filepath.Rel(config.GetCacheDir(), c.metaRoot)
	require.NoError(t, err)
	hourAgo := time.Now().Add(-time.Hour)
	changeMeta(t, filepath.Join(image, root, "file"), map[string]any{
		"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil, "Unclosed": nil, "UploadGeneration": nil, "ModTime": hourAgo, "ATime": hourAgo,
		"Rs": []map[string]int64{{"Pos": size / 2, "Size": 2}},
	})
	startOlderRclone(t, strings.Replace(filepath.Join(image, root, "file"), "vfsMeta", "vfs", 1), filepath.Join(image, root, "file"), filepath.Join(r.Fremote.Root(), "file"))
	log := captureLog(t, fs.SlogLevelNotice)
	c.opt.WriteBack = fs.Duration(time.Hour)
	for range 2 {
		withImage(t, c, image, func(c *Cache) {})
	}
	assert.Equal(t, 1, log.count("if a program was editing it in place when rclone stopped"))
	c.opt.WriteBack = fs.Duration(10 * time.Millisecond)
	withImage(t, c, image, func(c *Cache) {
		item, _ := c.get("file")
		require.NoError(t, item.Open(o))
		buf := make([]byte, 4)
		_, err := item.ReadAt(buf, size/2-1)
		require.NoError(t, err)
		assert.Equal(t, "ONNO", string(buf))
		require.NoError(t, item.Close(nil))
		require.Eventually(t, func() bool {
			body, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
			return err == nil && string(body) == strings.Repeat("O", size/2)+"NN"+strings.Repeat("O", size/2-2)
		}, 10*time.Second, time.Millisecond)
	})
}

// A hard stop of the machine costs what was written in the last seconds, of the
// data or of the metadata.
func TestHardStopWithWaitingFile(t *testing.T) {
	const size = 1 << 20
	legacy := map[string]any{"Changed": nil, "SourceEnd": nil, "Boot": nil, "Run": nil, "Unclosed": nil, "UploadGeneration": nil}
	body := strings.Repeat("N", size)
	write := func(content string) func(t *testing.T, osPath string) {
		return func(t *testing.T, osPath string) { require.NoError(t, os.WriteFile(osPath, []byte(content), 0o600)) }
	}
	hole := func(from int64) func(t *testing.T, osPath string) {
		return func(t *testing.T, osPath string) {
			require.NoError(t, os.Truncate(osPath, from))
			require.NoError(t, os.Truncate(osPath, size))
		}
	}
	none := func(*testing.T, string) {}
	for _, test := range []struct {
		name       string
		data, meta func(t *testing.T, osPath string)
		kept       string // the start of what is left
		sent       bool
		linux      bool
		again      bool // rclone 1.76.1 can start again before the new version does
	}{
		{name: "nothing lost", data: none, meta: none, kept: body, sent: true, again: true},
		{name: "data short", data: write(body[:size/2]), meta: none, kept: body[:size/2], again: true},
		{name: "data empty", data: write(""), meta: none, again: true},
		{name: "end of the data missing", data: hole(size / 2), meta: none, kept: body[:size/2], linux: true, again: true},
		{name: "all data missing", data: hole(0), meta: none, linux: true, again: true},
		{name: "metadata empty", data: none, meta: write(""), kept: body},
		{name: "metadata zeros", data: none, meta: write(strings.Repeat("\x00", 300)), kept: body},
		{name: "metadata cut", data: none, meta: write(`{"ModTime":"2026-12-2`), kept: body},
		{name: "metadata missing", data: none, meta: func(t *testing.T, osPath string) { require.NoError(t, os.Remove(osPath)) }, kept: body},
		{name: "metadata and data", data: write(body[:size/2]), meta: write(""), kept: body[:size/2]},
	} {
		for _, starts := range []int{-1, 0, 1, 2} { // of rclone 1.76.1 after the stop, -1 if the file is not from it
			older := starts >= 0
			if starts > 0 && !test.again {
				continue
			}
			for _, base := range []int{0, size / 4, 2 * size} {
				t.Run(fmt.Sprintf("%s/older rclone %v/started %d times/over another of %d", test.name, older, max(starts, 0), base), func(t *testing.T) {
					if test.linux && runtime.GOOS != "linux" {
						t.Skip("nothing is known of the holes")
					}
					r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 10*time.Millisecond)
					var o fs.Object
					old := ""
					if base > 0 {
						var err error
						old = strings.Repeat("O", base)
						r.WriteObject(context.Background(), "file", old, time.Now().Add(-100*time.Hour))
						o, err = c.fremote.NewObject(context.Background(), "file")
						require.NoError(t, err)
					}
					item, _ := c.get("file")
					require.NoError(t, item.Open(o))
					require.NoError(t, item.Truncate(0))
					_, err := item.WriteAt([]byte(body), 0)
					require.NoError(t, err)
					c.writeback.Suspend()
					require.NoError(t, item.Close(nil))
					image := killImage(t)
					rel := func(osPath string) string {
						rel, err := filepath.Rel(config.GetCacheDir(), osPath)
						require.NoError(t, err)
						return filepath.Join(image, rel)
					}
					data, meta := rel(c.toOSPath("file")), rel(c.toOSPathMeta("file"))
					fields := map[string]any{"Boot": "earlier"}
					if older {
						fields = maps.Clone(legacy)
					}
					before := time.Now().Add(-10000 * time.Hour) // the machine started later
					fields["ModTime"] = before
					changeMeta(t, meta, fields)
					test.data(t, data)
					require.NoError(t, os.Chtimes(data, before, before))
					test.meta(t, meta)
					for range starts {
						startOlderRclone(t, data, meta, filepath.Join(r.Fremote.Root(), "file"))
					}

					log := captureLog(t, slog.LevelError)
					for i := range 2 {
						withImage(t, c, image, func(c *Cache) {
							require.Eventually(t, func() bool {
								uploading, queued := c.writeback.Stats()
								return uploading+queued == 0
							}, 10*time.Second, time.Millisecond)
						})
						got, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "file"))
						if !os.IsNotExist(err) {
							require.NoError(t, err)
						}
						if test.sent {
							require.True(t, body == string(got))
							continue
						}
						require.True(t, old == string(got), "the remote has %d bytes", len(got))
						assert.Greater(t, log.count("vfs cache: "), i, "start %d", i+1)
						found := test.kept == ""
						require.NoError(t, filepath.WalkDir(filepath.Join(image, "vfs"), func(path string, d iofs.DirEntry, err error) error {
							if err != nil || d.IsDir() {
								return err
							}
							left, err := os.ReadFile(path)
							found = found || strings.HasPrefix(string(left), test.kept)
							return err
						}))
						assert.True(t, found, "the data is gone")
					}
				})
			}
		}
	}
}

// No size shows that an edit in place that was cut off is complete: also behind 1 MiB
// of new data it can be a mix of two files. So only a new copy releases it, also if
// the program had only added to the file.
func TestCutOffEditGetsLonger(t *testing.T) {
	const old = 1000
	for _, pos := range []int64{0, old} {
		r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
		r.WriteObject(context.Background(), "file", strings.Repeat("O", old), time.Now().Add(-100*time.Hour))
		o, err := c.fremote.NewObject(context.Background(), "file")
		require.NoError(t, err)
		item, _ := c.get("file")
		require.NoError(t, item.Open(o))
		_, err = item.WriteAt([]byte("NEW"), pos)
		require.NoError(t, err)
		image := killImage(t)
		for _, step := range []struct {
			cut  bool
			pos  int64
			size int
			held bool
		}{
			{pos: old, size: 128, held: true},
			{pos: old, size: minFilled, held: true},
			{pos: 0, size: 3 * minFilled, held: true}, // all of it, as by a second rsync --inplace
			{cut: true, size: old},
		} {
			var killed string
			withImage(t, c, image, func(c *Cache) {
				item, _ := c.get("file")
				require.NoError(t, item.Open(o))
				if step.cut {
					require.NoError(t, item.Truncate(0))
				}
				_, err := item.WriteAt(bytes.Repeat([]byte("N"), step.size), step.pos)
				require.NoError(t, err)
				item.Flush()
				killed = killImage(t)
				require.NoError(t, item.Close(nil))
			})
			for _, dir := range []string{image, killed} {
				withImage(t, c, dir, func(c *Cache) {
					item, _ := c.get("file")
					assert.Equal(t, step.held, item.cutOffReason() != "", "%d, %+v, killed %t", pos, step, dir == killed)
				})
			}
		}
	}
}

// A kill between a write of zeros and the save of the metadata must not make them
// count as growth.
func TestCutOffFileKilledBeforeSave(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
	write := func(item *Item, b []byte, pos int64) {
		_, err := item.WriteAt(b, pos)
		require.NoError(t, err)
	}
	item, _ := c.get("file")
	require.NoError(t, item.Open(nil))
	write(item, []byte("NEW"), 0)
	image := killImage(t)
	withImage(t, c, image, func(c *Cache) {
		item, _ := c.get("file")
		require.NoError(t, item.Open(nil))
		for range saveBurst + 1 { // from then on it is saved later
			write(item, []byte("NEW"), 0)
		}
		write(item, make([]byte, 2*minFilled), 3)
		item.Flush()
		image = killImage(t)
		require.NoError(t, item.Close(nil))
	})
	withImage(t, c, image, func(c *Cache) {
		item, _ := c.get("file")
		require.NoError(t, item.Open(nil))
		write(item, []byte("TAG"), 0)
		require.NoError(t, item.Close(nil))
		assert.NotEmpty(t, item.cutOffReason())
	})
}
