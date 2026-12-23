package vfscache

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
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
	require.NoError(t, os.CopyFS(image, os.DirFS(config.GetCacheDir())))
	return image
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
