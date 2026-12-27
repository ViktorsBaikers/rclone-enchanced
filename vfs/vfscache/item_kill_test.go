package vfscache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// killImage copies the cache directory as it is, as a kill of rclone leaves it.
func killImage(t *testing.T) string {
	image := t.TempDir()
	copyDir(t, config.GetCacheDir(), image)
	moveRecordsTo(t, image)
	return image
}

// copiedCache copies the cache directory like a backup or a move to another disk.
func copiedCache(t *testing.T) string {
	image := t.TempDir()
	copyDir(t, config.GetCacheDir(), image)
	return image
}

// moveRecordsTo makes the records of moves in image, a copy of the cache
// directory, ones of the files in it. A copy is another file than the original.
func moveRecordsTo(t *testing.T, image string) {
	records, err := globRecords(image)
	require.NoError(t, err)
	if len(records) == 0 {
		return
	}
	dir := filepath.Join(config.GetCacheDir(), "vfs")
	inImage := map[string]bool{noData: true}
	require.NoError(t, filepath.WalkDir(dir, func(osPath string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		id, err := dataID(osPath)
		require.NoError(t, err)
		copied, err := dataID(filepath.Join(image, "vfs", strings.TrimPrefix(osPath, dir)))
		require.NoError(t, err)
		inImage[copied] = true
		for _, record := range records {
			body, err := os.ReadFile(record)
			require.NoError(t, err)
			if d.IsDir() {
				number, _, _ := strings.Cut(id, " ")
				copiedNumber, _, _ := strings.Cut(copied, " ")
				body = bytes.ReplaceAll(body, []byte(`"MoveCache": "`+number+`"`), []byte(`"MoveCache": "`+copiedNumber+`"`))
			}
			for _, field := range []string{"MoveData", "MoveOver"} {
				body = bytes.ReplaceAll(body, []byte(`"`+field+`": "`+id+`"`), []byte(`"`+field+`": "`+copied+`"`))
			}
			require.NoError(t, os.WriteFile(record, body, 0o600))
		}
		return nil
	}))
	// The number of a file that is gone is free, so one of the image can have it.
	for _, record := range records {
		body, err := os.ReadFile(record)
		require.NoError(t, err)
		var info Info
		require.NoError(t, json.Unmarshal(body, &info))
		for field, id := range map[string]string{"MoveData": info.MoveData, "MoveOver": info.MoveOver} {
			if _, stat, _ := strings.Cut(id, " "); !inImage[id] {
				body = bytes.ReplaceAll(body, []byte(`"`+field+`": "`+id+`"`), []byte(`"`+field+`": "gone `+stat+`"`))
			}
		}
		require.NoError(t, os.WriteFile(record, body, 0o600))
	}
}

// copyDir copies the files of a directory with their times.
func copyDir(t *testing.T, from, to string) {
	require.NoError(t, os.MkdirAll(to, 0o700))
	require.NoError(t, os.CopyFS(to, os.DirFS(from)))
	require.NoError(t, filepath.WalkDir(from, func(osPath string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, osPath)
		if err != nil {
			return err
		}
		return os.Chtimes(filepath.Join(to, rel), fi.ModTime(), fi.ModTime())
	}))
}

// withImage runs use with a cache which starts on image.
func withImage(t *testing.T, c *Cache, image string, use func(c *Cache)) {
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(image))
	defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
	opt := *c.opt
	ctx, cancel := context.WithCancel(context.Background())
	again, err := New(ctx, c.fremote, &opt, addVirtual)
	require.NoError(t, err)
	defer again.Wait()
	defer cancel()
	use(again)
}

// readItem reads a file as the VFS does after it has listed the remote.
func readItem(t *testing.T, c *Cache, name string) []byte {
	o, err := c.fremote.NewObject(context.Background(), name)
	if err != nil {
		require.ErrorIs(t, err, fs.ErrorObjectNotFound)
		o = nil
	}
	item, _ := c.get(name)
	require.NoError(t, item.Open(o))
	size, err := item.GetSize()
	require.NoError(t, err)
	body := make([]byte, size)
	n, err := item.ReadAt(body, 0)
	if err != io.EOF {
		require.NoError(t, err)
	}
	require.NoError(t, item.Close(nil))
	return body[:n]
}

// Whenever rclone is killed while a file on the remote gets new contents, the
// file has afterwards everything that was written before, and of the change that
// was under way the state before or after it, but never bytes of the remote
// version that were gone already.
func TestKillWhileChanging(t *testing.T) {
	const name, size = "f", 40000
	remote := bytes.Repeat([]byte("R"), size)
	for seed := range int64(3) {
		for _, start := range []string{"edit", "truncate", "move over", "move over, listed", "after a restart"} {
			t.Run(fmt.Sprintf("%s %d", start, seed), func(t *testing.T) {
				ctx := context.Background()
				rnd := rand.New(rand.NewSource(seed))
				r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
				r.WriteObject(ctx, name, string(remote), time.Now().Add(-time.Hour))
				obj, err := c.fremote.NewObject(ctx, name)
				require.NoError(t, err)

				type state struct {
					image         string
					before, after []byte
					during        string
				}
				var images []state
				model, next, op := remote, remote, "start"
				previous := fsync
				fsync = func(f *os.File) error { return previous(f) }
				watch := func() {
					fsync = func(f *os.File) error {
						if rnd.Intn(4) == 0 {
							images = append(images, state{killImage(t), model, next, op + " (under way)"})
						}
						return previous(f)
					}
				}
				defer func() { fsync = previous }()

				var item *Item
				do := func(what string, after []byte, fn func() error) {
					op, next = what, after
					require.NoError(t, fn(), what)
					model = after
					images = append(images, state{killImage(t), model, model, op})
				}
				truncate := func(size int) {
					after := make([]byte, size)
					copy(after, model)
					do(fmt.Sprintf("truncate %d", size), after, func() error { return item.Truncate(int64(size)) })
				}
				write := func(off, n int) {
					after := make([]byte, max(len(model), off+n))
					copy(after, model)
					b := bytes.Repeat([]byte{byte('a' + rnd.Intn(26))}, n)
					copy(after[off:], b)
					do(fmt.Sprintf("write %d at %d", n, off), after, func() error {
						_, err := item.WriteAt(b, int64(off))
						return err
					})
				}
				switch start {
				case "edit", "truncate":
					item, _ = c.get(name)
					require.NoError(t, item.Open(obj))
					watch()
					if start == "truncate" {
						truncate(0)
					}
				default:
					item, _ = c.get("t")
					require.NoError(t, item.Open(nil))
					_, err = item.WriteAt(bytes.Repeat([]byte("n"), 10000), 0)
					require.NoError(t, err)
					require.NoError(t, item.Close(nil))
					require.NoError(t, c.Rename("t", name, nil))
					model = bytes.Repeat([]byte("n"), 10000)
					if start == "after a restart" {
						ctx, cancel := context.WithCancel(ctx)
						again, err := New(ctx, c.fremote, c.opt, addVirtual)
						require.NoError(t, err)
						c = again
						t.Cleanup(func() {
							cancel()
							again.Wait()
						})
						item, _ = c.get(name)
					}
					if start == "move over, listed" {
						require.NoError(t, item.Open(obj))
					} else {
						require.NoError(t, item.Open(nil))
					}
					watch()
				}
				for range 14 {
					switch n := rnd.Intn(10); {
					case n == 0:
						truncate(rnd.Intn(len(model) + 1))
					case n == 1:
						truncate(len(model) + rnd.Intn(10000))
					case n == 2:
						write(len(model)+rnd.Intn(3000), 1+rnd.Intn(3000))
					case n <= 5:
						write(len(model), 1+rnd.Intn(3000))
					default:
						write(rnd.Intn(len(model)+1), 1+rnd.Intn(3000))
					}
				}
				fsync = previous
				require.NoError(t, item.Close(nil))
				for _, s := range images {
					withImage(t, c, s.image, func(c *Cache) {
						got := readItem(t, c, name)
						okSize := len(got) >= min(len(s.before), len(s.after)) && len(got) <= max(len(s.before), len(s.after))
						if !assert.True(t, okSize, "%s: size %d, not from %d to %d", s.during, len(got), len(s.before), len(s.after)) {
							return
						}
						for i, b := range got {
							if (i >= len(s.before) || b != s.before[i]) && (i >= len(s.after) || b != s.after[i]) && (b != 0 || i < min(len(s.before), len(s.after))) {
								t.Errorf("%s: byte %d is %q", s.during, i, b)
								break
							}
						}
					})
				}
			})
		}
	}
}

// A download does not put the remote version over bytes that a program is just
// writing: they are in the file a moment before the ranges name them.
func TestWriteDuringDownload(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	r.WriteObject(ctx, "f", "RRRRRRRRRR", time.Now().Add(-time.Hour))
	obj, err := c.fremote.NewObject(ctx, "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	_, err = item.WriteAt([]byte("ww"), 0)
	require.NoError(t, err)
	item.mu.Lock()
	item.writing = ranges.Range{Pos: 2, Size: 4} // as WriteAt while it writes without the lock
	item.mu.Unlock()
	_, err = item.fd.WriteAt([]byte("wwww"), 2)
	require.NoError(t, err)
	downloaded := make(chan int)
	go func() {
		_, skipped, err := item.WriteAtNoOverwrite([]byte("RRRRRRRRRR"), 0)
		assert.NoError(t, err)
		downloaded <- skipped
	}()
	select {
	case <-downloaded:
		t.Error("the download did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	item.mu.Lock()
	item._written(2, 4)
	item.writing = ranges.Range{}
	item.cond.Broadcast()
	item.mu.Unlock()
	assert.Equal(t, 6, <-downloaded)
	got := make([]byte, 10)
	_, err = item.ReadAt(got, 0)
	require.NoError(t, err)
	assert.Equal(t, "wwwwwwRRRR", string(got))
	require.NoError(t, item.Close(nil))
}

// mv X doc, where X is on the remote and one or both of them have changes that
// are not uploaded: wherever rclone is killed, X or doc has afterwards what X
// had, here and on the remote after the uploads, and the changes of the old doc
// never go over it.
func TestKillWhileMovingOver(t *testing.T) {
	const x, doc = "contents of X on the remote", "old doc"
	for _, cached := range []string{"no", "clean", "changed"} {
		for _, docChanged := range []bool{true, false} {
			for _, remoteFails := range []bool{false, true} {
				t.Run(fmt.Sprintf("X cached: %s, doc changed: %v, remote fails: %v", cached, docChanged, remoteFails), func(t *testing.T) {
					ctx := context.Background()
					r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
					r.WriteObject(ctx, "d/X", x, time.Now().Add(-time.Hour))
					r.WriteObject(ctx, "doc", doc, time.Now().Add(-2*time.Hour))
					open := func(name string) *Item {
						o, err := c.fremote.NewObject(ctx, name)
						require.NoError(t, err)
						item, _ := c.get(name)
						require.NoError(t, item.Open(o))
						return item
					}
					want := x
					if cached != "no" {
						item := open("d/X")
						_, err := item.ReadAt(make([]byte, len(x)), 0)
						require.NoError(t, err)
						if cached == "changed" {
							_, err = item.WriteAt([]byte("CHANGES"), 3)
							require.NoError(t, err)
							want = x[:3] + "CHANGES" + x[10:]
						}
						require.NoError(t, item.Close(nil))
					}
					if docChanged {
						item := open("doc")
						_, err := item.WriteAt([]byte("unsent changes of the old doc"), 0)
						require.NoError(t, err)
						require.NoError(t, item.Close(nil))
					}

					type state struct{ cache, remote string }
					var states []state
					take := func() {
						for _, image := range []string{killImage(t), copiedCache(t)} {
							s := state{image, t.TempDir()}
							copyDir(t, r.Fremote.Root(), s.remote)
							states = append(states, s)
						}
					}
					previous := fsync
					fsync = func(f *os.File) error {
						take()
						return previous(f)
					}
					defer func() { fsync = previous }()

					obj, err := c.fremote.NewObject(ctx, "d/X")
					require.NoError(t, err)
					pause := c.PauseUploads("d/X", "doc")
					require.NoError(t, pause.RecordMove("d/X", "doc", obj, true))
					take()
					if !remoteFails {
						newObj, err := c.fremote.Features().Move(ctx, obj, "doc")
						require.NoError(t, err)
						take()
						require.NoError(t, c.RenameCaptured("d/X", "doc", newObj, nil, pause, func(swap func() error) error {
							take()
							defer take()
							return swap()
						}))
					}
					pause.Resume()
					take()
					fsync = previous
					entries, err := os.ReadDir(c.metaTmp)
					require.NoError(t, err)
					for _, entry := range entries {
						assert.NotContains(t, entry.Name(), movePrefix)
					}

					for i, s := range states {
						withRemote(t, r.Fremote.Root(), s.remote, func() {
							withImage(t, c, s.cache, func(c *Cache) {
								readBoth := func(cached bool) (gotX, gotDoc string) {
									for name, got := range map[string]*string{"d/X": &gotX, "doc": &gotDoc} {
										if cached && c.has(name) {
											*got = string(readItem(t, c, name))
										} else if _, err := c.fremote.NewObject(ctx, name); err == nil {
											*got = readRemote(t, r, name)
										}
									}
									return gotX, gotDoc
								}
								gotX, gotDoc := readBoth(true)
								assert.True(t, gotX == want || gotDoc == want, "state %d of %d: X %q, doc %q", i, len(states), gotX, gotDoc)
								if cached == "changed" {
									assert.True(t, gotX != x && gotDoc != x || gotX == want, "state %d of %d: X %q, doc %q", i, len(states), gotX, gotDoc)
								}
								for _, item := range c.item {
									if item.IsDirty() {
										require.NoError(t, item.store(ctx, nil))
									}
								}
								sentX, sentDoc := readBoth(false)
								assert.True(t, sentX == want || sentDoc == want, "state %d of %d, uploaded: X %q, doc %q", i, len(states), sentX, sentDoc)
							})
						})
					}
				})
			}
		}
	}
}

// After a kill in the middle of mv X doc something else uses the cache which does
// not know the record of the move: an older rclone or a mount of a folder of the
// remote. What it changed stays, whatever the record says.
func TestRecordOfOlderFiles(t *testing.T) {
	const x, doc, late = "changes of X..", "changes of doc", "written later."
	names := []string{"d/X", "doc"}
	for _, act := range []string{"write X", "write uncached X", "upload", "remove X", "rename X", "write doc", "nothing"} {
		for _, older := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, older: %v", act, older), func(t *testing.T) {
				ctx := context.Background()
				r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
				change := func(c *Cache, name, contents string) {
					o, err := c.fremote.NewObject(ctx, name)
					if err != nil {
						o = nil
					}
					item, _ := c.get(name)
					require.NoError(t, item.Open(o))
					require.NoError(t, item.Truncate(0))
					_, err = item.WriteAt([]byte(contents), 0)
					require.NoError(t, err)
					require.NoError(t, item.Close(nil))
				}
				for i, name := range names {
					r.WriteObject(ctx, name, "on the remote", time.Now().Add(-time.Hour))
					if name != "d/X" || act != "write uncached X" {
						change(c, name, []string{x, doc}[i])
					}
				}
				type state struct{ cache, remote string }
				var states []state
				take := func() {
					s := state{killImage(t), t.TempDir()}
					copyDir(t, r.Fremote.Root(), s.remote)
					states = append(states, s)
				}
				obj, err := c.fremote.NewObject(ctx, "d/X")
				require.NoError(t, err)
				pause := c.PauseUploads(names...)
				require.NoError(t, pause.RecordMove("d/X", "doc", obj, true))
				take()
				newObj, err := c.fremote.Features().Move(ctx, obj, "doc")
				require.NoError(t, err)
				take()
				require.NoError(t, c.RenameCaptured("d/X", "doc", newObj, nil, pause, func(swap func() error) error {
					take()
					defer take()
					return swap()
				}))
				pause.Resume()

				for i, s := range states {
					withRemote(t, r.Fremote.Root(), s.remote, func() {
						records, err := globRecords(s.cache)
						require.NoError(t, err)
						if act == "write uncached X" && i == len(states)-1 {
							require.Empty(t, records)
							return
						}
						require.Len(t, records, 1)
						hidden := filepath.Join(s.cache, "hidden")
						require.NoError(t, os.Rename(records[0], hidden))
						uploaded := ""
						withImage(t, c, s.cache, func(c *Cache) {
							switch act {
							case "write X", "write uncached X":
								change(c, "d/X", late)
							case "remove X", "rename X":
								if o, err := c.fremote.NewObject(ctx, "d/X"); err == nil {
									require.NoError(t, o.Remove(ctx))
								}
								if act == "remove X" {
									c.Remove("d/X")
								} else if c.has("d/X") {
									require.NoError(t, c.Rename("d/X", "other", nil))
								}
							case "write doc":
								change(c, "doc", late)
							case "upload":
								for name, item := range c.item {
									if item.IsDirty() {
										require.NoError(t, item.store(ctx, nil), name)
									}
								}
								uploaded = readRemote(t, r, "d/X") + "," + readRemote(t, r, "doc")
							}
						})
						if older && act != "nothing" {
							dropNewFields(t, s.cache)
						}
						require.NoError(t, os.Rename(hidden, records[0]))
						withImage(t, c, s.cache, func(c *Cache) {
							for name, item := range c.item {
								if item.IsDirty() {
									require.NoError(t, item.store(ctx, nil), name)
								}
							}
						})
						gotX, gotDoc := readRemote(t, r, "d/X"), readRemote(t, r, "doc")
						if act == "write uncached X" && gotDoc == "on the remote" { // what was in X
							assert.Equal(t, []string{doc}, keptData(t, s.cache), "state %d", i)
							gotDoc = doc
						}
						switch act {
						case "write X", "write uncached X":
							assert.Equal(t, late, gotX, "state %d", i)
							assert.Contains(t, []string{x, doc}, gotDoc, "state %d", i)
						case "upload":
							assert.Equal(t, uploaded, gotX+","+gotDoc, "state %d", i)
						case "write doc":
							assert.Equal(t, late, gotDoc, "state %d", i)
						case "nothing":
							assert.Contains(t, []string{x + "," + doc, "," + x}, gotX+","+gotDoc, "state %d", i)
						default:
							assert.Empty(t, keptData(t, s.cache))
							assert.Empty(t, gotX, "state %d", i)
							assert.Contains(t, []string{x, doc}, gotDoc, "state %d", i)
						}
						records, err = globRecords(s.cache)
						require.NoError(t, err)
						assert.Empty(t, records)
					})
				}
			})
		}
	}
}

// If the metadata of a file is saved while it is renamed, the record is written
// again. A kill right after that is like one before it.
func TestKillAfterSecondRecord(t *testing.T) {
	ctx := context.Background()
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	for _, name := range []string{"X", "doc"} {
		r.WriteObject(ctx, name, "contents of "+name, time.Now().Add(-time.Hour))
		o, err := c.fremote.NewObject(ctx, name)
		require.NoError(t, err)
		item, _ := c.get(name)
		require.NoError(t, item.Open(o))
		_, err = item.WriteAt([]byte("CHANGED"), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	o, err := c.fremote.NewObject(ctx, "X")
	require.NoError(t, err)
	o, err = c.fremote.Features().Move(ctx, o, "doc")
	require.NoError(t, err)
	item, _ := c.get("X")
	image := ""
	previous := fsync
	defer func() { fsync = previous }()
	fsync = func(f *os.File) error {
		if _, err := os.Stat(c.toOSPath("X")); !os.IsNotExist(err) || image != "" {
			return previous(f)
		} else if !strings.HasPrefix(filepath.Base(f.Name()), ".admission-") {
			item.saves++ // as for a save between the first record and now
			return previous(f)
		}
		image = killImage(t)
		records, err := globRecords(image)
		require.NoError(t, err)
		require.Len(t, records, 1)
		require.NoError(t, os.Rename(filepath.Join(filepath.Dir(records[0]), filepath.Base(f.Name())), records[0]))
		moveRecordsTo(t, image)
		return previous(f)
	}
	require.NoError(t, c.Rename("X", "doc", o))
	fsync = previous
	require.NotEmpty(t, image)
	withImage(t, c, image, func(c *Cache) {
		assert.Equal(t, "CHANGEDs of X", string(readItem(t, c, "doc")))
		assert.Empty(t, keptData(t, image))
	})
}

// If rclone is killed while a file is renamed and then the cache is copied, the
// file has one of the names. If the copy lost the exact times, it can also be kept
// aside.
func TestCopyCacheAfterKill(t *testing.T) {
	const contents, old = "contents that are only here", "old contents"
	ctx := context.Background()
	for _, target := range []string{"free", "clean", "changed", "same size and time"} {
		for _, isNew := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, new %v", target, isNew), func(t *testing.T) {
				r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
				write := func(name, remote, body string) {
					var o fs.Object
					if remote != "" {
						r.WriteObject(ctx, name, remote, time.Now().Add(-time.Hour))
						var err error
						o, err = c.fremote.NewObject(ctx, name)
						require.NoError(t, err)
					}
					item, _ := c.get(name)
					require.NoError(t, item.Open(o))
					if body != "" {
						_, err := item.WriteAt([]byte(body), 0)
						require.NoError(t, err)
					} else {
						_, err := item.ReadAt(make([]byte, len(remote)), 0)
						require.NoError(t, err)
					}
					require.NoError(t, item.Close(nil))
				}
				write("A", map[bool]string{false: "remote A"}[isNew], contents)
				same := target == "same size and time"
				switch {
				case same:
					write("B", old, strings.ToUpper(contents))
					now := time.Now()
					require.NoError(t, os.Chtimes(c.toOSPath("A"), now, now))
					require.NoError(t, os.Chtimes(c.toOSPath("B"), now, now))
				case target == "changed":
					write("B", old, "changed B")
				case target == "clean":
					write("B", old, "")
				}

				var images []string
				previous := fsync
				defer func() { fsync = previous }()
				fsync = func(f *os.File) error {
					images = append(images, copiedCache(t))
					return previous(f)
				}
				require.NoError(t, c.Rename("A", "B", nil))
				images = append(images, copiedCache(t))
				fsync = previous

				for i, image := range images {
					for _, exact := range []bool{true, false} {
						if !exact {
							require.NoError(t, filepath.WalkDir(filepath.Join(image, "vfs"), func(osPath string, d os.DirEntry, err error) error {
								if err != nil || d.IsDir() {
									return err
								}
								day := time.Now().Truncate(24 * time.Hour)
								return os.Chtimes(osPath, day, day)
							}))
						}
						dir := t.TempDir()
						copyDir(t, image, dir)
						withImage(t, c, dir, func(c *Cache) {
							var found []string
							for _, name := range []string{"A", "B"} {
								if c.has(name) {
									found = append(found, string(readItem(t, c, name)))
								}
							}
							if !exact || same {
								found = append(found, keptData(t, dir)...)
							}
							assert.Contains(t, found, contents, "image %d of %d, exact %v", i+1, len(images), exact)
							for _, item := range c.item {
								if item.IsDirty() {
									body := string(readItem(t, c, item.name))
									assert.Contains(t, []string{contents, strings.ToUpper(contents), "changed Bnts"}, body)
								}
							}
						})
					}
				}
			})
		}
	}
}

// A record of a rename is not finished with another file of the same size and
// time, as rclone 1.76.1 and a program that keeps times can leave it.
func TestRecordOfReplacedFile(t *testing.T) {
	for _, moved := range []bool{false, true} {
		t.Run(fmt.Sprintf("data moved %v", moved), func(t *testing.T) {
			_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			for name, body := range map[string]string{"A": "contents of A", "B": "contents of B, longer"} {
				item, _ := c.get(name)
				require.NoError(t, item.Open(nil))
				_, err := item.WriteAt([]byte(body), 0)
				require.NoError(t, err)
				require.NoError(t, item.Close(nil))
			}
			item, _ := c.get("A")
			item.mu.Lock()
			_, err := item._recordMove("A", "B", false, nil)
			item.mu.Unlock()
			require.NoError(t, err)
			image := killImage(t)
			paths := map[string]string{}
			for _, name := range []string{"A", "B"} {
				paths[name] = filepath.Join(image, "vfs", strings.TrimPrefix(c.toOSPath(name), filepath.Join(config.GetCacheDir(), "vfs")))
			}
			fi, err := os.Stat(paths["A"])
			require.NoError(t, err)
			other := paths["A"] + ".other"
			require.NoError(t, os.WriteFile(other, []byte("CONTENTS OF A"), 0o600))
			require.NoError(t, os.Chtimes(other, fi.ModTime(), fi.ModTime()))
			if moved {
				require.NoError(t, os.Rename(other, paths["B"]))
				require.NoError(t, os.Remove(paths["A"]))
			} else {
				require.NoError(t, os.Rename(other, paths["A"]))
			}
			withImage(t, c, image, func(c *Cache) {
				if moved {
					assert.Equal(t, []string{"CONTENTS OF A"}, keptData(t, image))
					return
				}
				assert.Equal(t, "CONTENTS OF A", string(readItem(t, c, "A")))
				assert.Equal(t, "contents of B, longer", string(readItem(t, c, "B")))
			})
		})
	}
}

// silentFs does not answer lookups while it is silent.
type silentFs struct {
	fs.Fs
	silent atomic.Bool
}

func (f *silentFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	if f.silent.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.Fs.NewObject(ctx, remote)
}

// A record of a move does not hold up the start for long. The files follow when
// the remote answers, also those of two moves onto one name.
func TestStartWithRecordAndSilentRemote(t *testing.T) {
	ctx := context.Background()
	previous := moveCheckTimeout
	moveCheckTimeout = 50 * time.Millisecond
	defer func() { moveCheckTimeout = previous }()
	f := &silentFs{}
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { f.Fs = inner; return f }, 24*time.Hour)
	for _, name := range []string{"X", "Y", "doc"} {
		r.WriteObject(ctx, name, "old "+name, time.Now().Add(-time.Hour))
		o, err := c.fremote.NewObject(ctx, name)
		require.NoError(t, err)
		item, _ := c.get(name)
		require.NoError(t, item.Open(o))
		_, err = item.WriteAt([]byte("NEW"), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	for _, name := range []string{"X", "Y"} {
		o, err := c.fremote.NewObject(ctx, name)
		require.NoError(t, err)
		pause := c.PauseUploads(name, "doc")
		defer pause.Resume()
		require.NoError(t, pause.RecordMove(name, "doc", o, true))
		if name == "Y" {
			_, err = c.fremote.Features().Move(ctx, o, "doc")
			require.NoError(t, err)
			break
		}
		for _, item := range pause.items { // the second one would wait
			item.mu.Lock()
			item._resume(pause)
			item.mu.Unlock()
		}
	}
	f.silent.Store(true)
	start := time.Now()
	withImage(t, c, killImage(t), func(c *Cache) {
		assert.Less(t, time.Since(start), 5*time.Second)
		for _, name := range []string{"X", "Y", "doc"} {
			require.ErrorIs(t, c.Item(name).Open(nil), errMoveUnknown)
			assert.True(t, c.HeldInTree(name))
			assert.NotEmpty(t, c.GuardHeldItem(name))
		}
		_, queued := c.writeback.Stats()
		assert.Zero(t, queued)
		f.silent.Store(false)
		require.Eventually(t, func() bool {
			_, queued = c.writeback.Stats()
			return queued == 2
		}, 20*time.Second, 10*time.Millisecond)
		assert.Equal(t, "NEW X", string(readItem(t, c, "X")))
		assert.Equal(t, "NEW Y", string(readItem(t, c, "doc")))
		assert.Empty(t, readItem(t, c, "Y"))
	})
}

// globRecords returns the records of moves below the cache directory dir.
func globRecords(dir string) (records []string, err error) {
	err = filepath.WalkDir(filepath.Join(dir, "vfsMeta", metaTmpDir), func(osPath string, d os.DirEntry, err error) error {
		if os.IsNotExist(err) {
			return nil
		} else if err == nil && strings.HasPrefix(d.Name(), "move") {
			records = append(records, osPath)
		}
		return err
	})
	return records, err
}

// dropNewFields makes the metadata below the cache directory dir what an older
// rclone writes.
func dropNewFields(t *testing.T, dir string) {
	require.NoError(t, filepath.WalkDir(filepath.Join(dir, "vfsMeta"), func(osPath string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		var info map[string]any
		body, err := os.ReadFile(osPath)
		if err != nil || json.Unmarshal(body, &info) != nil {
			return err
		}
		for key := range info {
			if !slices.Contains([]string{"ModTime", "ATime", "Size", "Rs", "Fingerprint", "Dirty"}, key) {
				delete(info, key)
			}
		}
		if body, err = json.Marshal(info); err != nil {
			return err
		}
		return os.WriteFile(osPath, body, 0o600)
	}))
}

// withRemote runs use with the contents of dir in place of those of root.
func withRemote(t *testing.T, root, dir string, use func()) {
	kept := root + ".kept"
	require.NoError(t, os.Rename(root, kept))
	defer func() {
		require.NoError(t, os.RemoveAll(root))
		require.NoError(t, os.Rename(kept, root))
	}()
	copyDir(t, dir, root)
	use()
}

// Linux reports a failed sync once. If the background got it, the next fsync of
// the program still has to fail.
func TestFsyncReportsBackgroundFailure(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	item, _ := c.get("f")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	previous := fsync
	defer func() { fsync = previous }()
	fsync = func(f *os.File) error { return errors.New("I/O error") }
	_, err = item.syncNew(map[string]struct{}{})
	require.Error(t, err)
	fsync = previous
	_, err = item.syncNew(map[string]struct{}{}) // finds nothing wrong
	require.NoError(t, err)
	require.ErrorContains(t, item.Sync(), "I/O error")
	require.NoError(t, item.Sync())
	require.NoError(t, item.Close(nil))
}

// A file which is held up, as while the remote removes it, does not hold up the
// background sync of the others.
func TestSyncerSkipsBusyItem(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	c.syncDelay = 10 * time.Millisecond
	for i := range 10 {
		item, _ := c.get(fmt.Sprintf("f%d", i))
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("contents"), 0)
		require.NoError(t, err)
	}
	pause := c.PauseUploads("f4")
	for i := range 10 {
		c.syncSoon(c.item[fmt.Sprintf("f%d", i)])
	}
	synced := func() (n int) {
		for i := range 10 {
			item := c.item[fmt.Sprintf("f%d", i)]
			item.mu.Lock()
			if !item._unsynced() {
				n++
			}
			item.mu.Unlock()
		}
		return n
	}
	assert.Eventually(t, func() bool { return synced() == 9 }, 10*time.Second, 10*time.Millisecond)
	pause.Resume()
	assert.Eventually(t, func() bool { return synced() == 10 }, 10*time.Second, 10*time.Millisecond)
	for i := range 10 {
		require.NoError(t, c.item[fmt.Sprintf("f%d", i)].Close(nil))
	}
}

// Moves of different files do not wait for the syncs of each other.
func TestMovesRunSideBySide(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	const files = 4
	for i := range files {
		for _, name := range []string{"t%d", "doc%d"} {
			item, _ := c.get(fmt.Sprintf(name, i))
			require.NoError(t, item.Open(nil))
			_, err := item.WriteAt([]byte(name), 0)
			require.NoError(t, err)
			require.NoError(t, item.Close(nil))
		}
	}
	previous, together := fsync, make(chan struct{})
	defer func() { fsync = previous }()
	var waiting atomic.Int32
	fsync = func(f *os.File) error {
		if strings.Contains(f.Name(), metaTmpDir) {
			if waiting.Add(1) == files {
				close(together)
			}
			select {
			case <-together:
			case <-time.After(5 * time.Second):
				t.Error("a move waits for another one")
			}
		}
		return previous(f)
	}
	var wg sync.WaitGroup
	for i := range files {
		wg.Go(func() { assert.NoError(t, c.Rename(fmt.Sprintf("t%d", i), fmt.Sprintf("doc%d", i), nil)) })
	}
	wg.Wait()
	for i := range files {
		assert.Equal(t, "t%d", string(readItem(t, c, fmt.Sprintf("doc%d", i))))
	}
}

// An upload can end between the look at the object of a file, which has none
// yet, and the opening of the cached file. That does not take the file for one
// which was deleted on the remote, whether or not it is already open.
func TestOpenWhileUploadEnds(t *testing.T) {
	for _, isOpen := range []bool{false, true} {
		_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
		item := c.HandleItem("f", t, true)
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("contents"), 0)
		require.NoError(t, err)
		if !isOpen {
			require.NoError(t, item.Close(nil))
		}
		var o fs.Object
		opened, err := c.OpenHandle(item, func() (fs.Object, error) {
			before := o
			if o == nil {
				require.NoError(t, item.store(context.Background(), func(uploaded fs.Object) { o = uploaded }))
			}
			return before, nil
		}, func() (*Item, error) { return c.HandleItem("f", t, false), nil })
		require.NoError(t, err)
		assert.Same(t, item, opened)
		buf := make([]byte, len("contents"))
		_, err = opened.ReadAt(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, "contents", string(buf))
		require.NoError(t, opened.Close(nil))
		if isOpen {
			require.NoError(t, item.Close(nil))
		}
		c.ReleaseHandle(opened)
	}
}

// A kill in the middle of a truncation leaves a file that is cut, but does not
// say where. What is then added to it is not mixed with the remote version, even
// if the next kill comes before the ranges of the last write are on the disk.
func TestKillWhileTruncatingAndAppending(t *testing.T) {
	const name, size, cut = "f", 40000, 100
	remote := bytes.Repeat([]byte("R"), size)
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	r.WriteObject(ctx, name, string(remote), time.Now().Add(-time.Hour))
	obj, err := c.fremote.NewObject(ctx, name)
	require.NoError(t, err)
	item, _ := c.get(name)
	require.NoError(t, item.Open(obj))
	var images []string
	previous := fsync
	fsync = func(f *os.File) error {
		images = append(images, killImage(t))
		return previous(f)
	}
	defer func() { fsync = previous }()
	require.NoError(t, item.Truncate(cut))
	fsync = previous
	images = append(images, killImage(t))
	require.NoError(t, item.Close(nil))

	short := 0
	for _, image := range images {
		var model []byte
		var second string
		withImage(t, c, image, func(c *Cache) {
			model = readItem(t, c, name)
			item, _ := c.get(name)
			require.NoError(t, item.Open(obj))
			for _, b := range []string{"a", "b"} {
				if b == "b" {
					second = killImage(t)
				}
				_, err := item.WriteAt(bytes.Repeat([]byte(b), 1000), int64(len(model)))
				require.NoError(t, err)
				model = append(model, bytes.Repeat([]byte(b), 1000)...)
			}
			// the last write is in the data, but not in the metadata
			data, err := os.ReadFile(c.toOSPath(name))
			require.NoError(t, err)
			rel, err := filepath.Rel(config.GetCacheDir(), c.toOSPath(name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(second, rel), data, 0o600))
			require.NoError(t, item.Close(nil))
		})
		if len(model) < size {
			short++
		}
		withImage(t, c, second, func(c *Cache) {
			body := readItem(t, c, name)
			assert.True(t, bytes.Equal(model, body), "%d bytes, %d of them from the remote version, want %d", len(body), bytes.Count(body, []byte("R")), len(model))
		})
	}
	assert.Greater(t, short, 1)
}

// countingFs counts the lookups.
type countingFs struct {
	fs.Fs
	lookups atomic.Int32
}

func (f *countingFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	f.lookups.Add(1)
	return f.Fs.NewObject(ctx, remote)
}

// After the time limit of the start the remote is not asked for the other records,
// as each request would first wait in the pacer.
func TestNoLookupsAfterTimeLimit(t *testing.T) {
	remote := &countingFs{}
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { remote.Fs = f; return remote }, 24*time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.hasMoved(ctx, Info{MoveFrom: "A", MoveTo: "B"})
	require.ErrorIs(t, err, errMoveUnknown)
	assert.Zero(t, remote.lookups.Load())
}

// A file that is removed while it is loaded again does not come back.
func TestReloadOfRemovedFile(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	item, _ := c.get("f")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	require.NoError(t, item.addVirtual())
	assert.Len(t, avInfos.get(), 1)
	avInfos.reset()
	c.Remove("f")
	require.NoError(t, item.addVirtual()) // the open handle still has the data
	assert.Empty(t, avInfos.get())
	require.NoError(t, item.Close(nil))
}

// Cleaning the cache does not remove what is written to a file at that moment.
func TestCleanWhileWriting(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	for i := range 5000 { // with a long queue its lock is held longer
		c.writeback.Add(0, fmt.Sprintf("queued%d", i), 1, true, func(context.Context) error { return nil })
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(stop)
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				c.writeback.Queue()
			}
		}
	})
	for i := range 100 {
		item, _ := c.get(fmt.Sprintf("f%d", i))
		done := make(chan struct{})
		go func() {
			defer close(done)
			item.RemoveNotInUse(0, false)
		}()
		time.Sleep(time.Duration(i) * time.Microsecond)
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("contents"), 0)
		require.NoError(t, err)
		<-done
		require.NoError(t, item.Close(nil))
		require.True(t, item.IsDirty(), "file %d", i)
		body, err := os.ReadFile(c.toOSPath(item.name))
		require.NoError(t, err)
		require.Equal(t, "contents", string(body))
	}
}
