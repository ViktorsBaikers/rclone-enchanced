package vfscache

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowCloseObject is an object whose downloads end only after gate is closed.
type slowCloseObject struct {
	fs.Object
	gate chan struct{}
}

type slowCloser struct {
	io.ReadCloser
	gate chan struct{}
}

func (o slowCloseObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	in, err := o.Object.Open(ctx, options...)
	return slowCloser{in, o.gate}, err
}

func (s slowCloser) Close() error {
	<-s.gate
	return s.ReadCloser.Close()
}

// newClosingItem makes an item whose close waits for its download until gate
// is closed. closed is closed after that.
func newClosingItem(t *testing.T, c *Cache, o fs.Object, gate chan struct{}) (item *Item, closed chan struct{}) {
	item, _ = c.get(o.Remote())
	require.NoError(t, item.Open(slowCloseObject{o, gate}))
	_, err := item.ReadAt(make([]byte, 8), 0)
	require.NoError(t, err)
	closed = make(chan struct{})
	go func() {
		defer close(closed)
		assert.NoError(t, item.Close(nil))
	}()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.closing != nil
	}, 5*time.Second, time.Millisecond)
	return item, closed
}

// An item that is being closed saves its metadata at the end. If the cleaner
// takes it out of the cache before that, it saves them over those of the next
// item of the file, which may have unsent changes.
func TestCleanWhileClosing(t *testing.T) {
	for name, clean := range map[string]func(c *Cache){
		"unused":     func(c *Cache) { c.purgeOverQuota() },
		"over quota": func(c *Cache) { c.purgeClean() },
		"old":        func(c *Cache) { c.purgeOld(time.Nanosecond) },
	} {
		t.Run(name, func(t *testing.T) {
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			ctx := context.Background()
			r.WriteObject(ctx, "f", strings.Repeat("remote  ", 1<<18), time.Now().Add(-time.Hour))
			o, err := r.Fremote.NewObject(ctx, "f")
			require.NoError(t, err)
			gate := make(chan struct{})
			_, closed := newClosingItem(t, c, o, gate)
			c.opt.CacheMaxSize = 1
			c.updateUsed()
			clean(c)

			changed := make(chan struct{})
			go func() { // it may have to wait for the close
				defer close(changed)
				item, _ := c.get("f")
				if !assert.NoError(t, item.Open(o)) {
					return
				}
				_, err := item.WriteAt([]byte("CHANGED!"), 0)
				assert.NoError(t, err)
				assert.NoError(t, item.Close(nil))
			}()
			select {
			case <-changed:
			case <-time.After(100 * time.Millisecond):
			}
			close(gate)
			<-closed
			<-changed

			var info Info
			_, err = info.read(c.toOSPathMeta("f"))
			require.NoError(t, err)
			assert.True(t, info.Dirty, "the metadata of the unsent change was replaced")
		})
	}
}

// Closes that hang do not stop the cleaner from freeing the rest, and their
// items are removed after they end.
func TestCleanWithHangingCloses(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	gate := make(chan struct{})
	var closed []chan struct{}
	for i := range 20 {
		name := fmt.Sprintf("f%d", i)
		r.WriteObject(ctx, name, strings.Repeat("remote  ", 1<<10), time.Now().Add(-time.Hour))
		o, err := r.Fremote.NewObject(ctx, name)
		require.NoError(t, err)
		if i < 10 {
			_, done := newClosingItem(t, c, o, gate)
			closed = append(closed, done)
			continue
		}
		item, _ := c.get(name)
		require.NoError(t, item.Open(o))
		_, err = item.ReadAt(make([]byte, 1<<13), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	c.opt.CacheMaxSize = 1
	c.clean(false)
	assert.Equal(t, 10, c.Stats()["files"])
	assert.Equal(t, false, c.Stats()["outOfSpace"])

	close(gate)
	for _, done := range closed {
		<-done
	}
	c.clean(false)
	assert.Equal(t, 0, c.Stats()["files"])
	assert.Equal(t, int64(0), c.Stats()["bytesUsed"])
}

// After a reset the missing parts of a changed file come from the version it
// was changed from too.
func TestResetKeepsVersion(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	r.WriteObject(ctx, "f", strings.Repeat("A", 4<<20), time.Now().Add(-time.Hour))
	o, err := r.Fremote.NewObject(ctx, "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(o))
	buf := make([]byte, 8)
	_, err = item.ReadAt(buf, 0)
	require.NoError(t, err)
	result, _, err := item.Reset()
	require.NoError(t, err)
	require.Equal(t, ResetComplete, result)

	_, err = item.WriteAt([]byte("CHANGED!"), 0)
	require.NoError(t, err)
	r.WriteObject(ctx, "f", strings.Repeat("B", 4<<20), time.Now())
	_, err = item.ReadAt(buf, 3<<20)
	assert.ErrorContains(t, err, "no longer has the version")
	assert.NotEqual(t, "BBBBBBBB", string(buf))
}

// A program goes on with an open file, and what it writes is a change of that,
// also if the cleaner takes the data after the folder was renamed or together with
// the folder in the cache.
func TestResetOfOpenFileInFolder(t *testing.T) {
	for name, act := range map[string]func(t *testing.T, c *Cache){
		"folder renamed": func(t *testing.T, c *Cache) {
			ctx := context.Background()
			o, err := c.fremote.NewObject(ctx, "d/f")
			require.NoError(t, err)
			_, err = c.fremote.Features().Move(ctx, o, "e/f")
			require.NoError(t, err)
			require.NoError(t, c.DirRename("d", "e", nil))
		},
		"folder removed": func(t *testing.T, c *Cache) {
			require.NoError(t, os.RemoveAll(c.toOSPath("d")))
			require.NoError(t, os.RemoveAll(c.toOSPathMeta("d")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			ctx := context.Background()
			r.WriteObject(ctx, "d/f", "0123456789", time.Now().Add(-time.Hour))
			o, err := r.Fremote.NewObject(ctx, "d/f")
			require.NoError(t, err)
			item, _ := c.get("d/f")
			require.NoError(t, item.Open(o))
			buf := make([]byte, 10)
			_, err = item.ReadAt(buf, 0)
			require.NoError(t, err)
			act(t, c)
			_, _, err = item.Reset()
			require.NoError(t, err)

			_, err = item.WriteAt([]byte("NEW"), 4)
			require.NoError(t, err)
			_, err = item.ReadAt(buf, 0)
			require.NoError(t, err)
			assert.Equal(t, "0123NEW789", string(buf))
			require.NoError(t, item.Close(nil))
			require.NoError(t, item.store(ctx, nil))
			assert.Equal(t, "0123NEW789", readRemote(t, r, item.GetName()))
		})
	}
}

// The resets after a full disk are repeated while other files come and go.
func TestRetryFailedResetsWhileInUse(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 2000 {
			c.get(fmt.Sprintf("f%d", i))
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		c.mu.Lock()
		for i := range 100 {
			c.errItems[fmt.Sprintf("failed%d", i)] = nil
		}
		c.mu.Unlock()
		c.retryFailedResets()
	}
}

// The cleaner of a cache which was shut down does not remove files of the next
// cache in the same directory.
func TestCleanerEndsWithCache(t *testing.T) {
	r, old := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	r.WriteObject(context.Background(), "f", "remote", time.Now().Add(-time.Hour))
	o, err := r.Fremote.NewObject(context.Background(), "f")
	require.NoError(t, err)
	opt := *old.opt
	opt.CachePollInterval, opt.CacheMaxAge = fs.Duration(time.Millisecond), 1
	for range 20 {
		ctx, cancel := context.WithCancel(context.Background())
		c, err := New(ctx, r.Fremote, &opt, addVirtual)
		require.NoError(t, err)
		item, _ := c.get("f")
		require.NoError(t, item.Open(o))
		_, err = item.ReadAt(make([]byte, 6), 0)
		require.NoError(t, err)
		c.reserveMu.Lock() // holds the cleaner in a pass
		time.Sleep(5 * time.Millisecond)
		require.NoError(t, item.Close(nil))

		cancel()
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			c.Wait()
		}()
		select {
		case <-ended:
		case <-time.After(20 * time.Millisecond):
			c.reserveMu.Unlock()
			<-ended
			c.reserveMu.Lock()
		}

		next, err := New(context.Background(), r.Fremote, old.opt, addVirtual)
		require.NoError(t, err)
		changed, _ := next.get("f")
		require.NoError(t, changed.Open(o))
		_, err = changed.WriteAt([]byte("CHANGED"), 0)
		require.NoError(t, err)
		require.NoError(t, changed.Close(nil))
		c.reserveMu.Unlock()
		time.Sleep(5 * time.Millisecond)
		require.True(t, changed.Exists(), "the unsent change was removed")
		next.Remove("f")
	}
}

// lateFs answers a lookup when gate is closed, also after a cancel.
type lateFs struct {
	fs.Fs
	asked chan struct{}
	gate  chan struct{}
}

func (f lateFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	close(f.asked)
	<-f.gate
	return f.Fs.NewObject(context.WithoutCancel(ctx), remote)
}

// An upload that fetches missing parts saves the metadata at its end. After
// Wait that would replace the metadata of the next cache.
func TestFetchEndsWithCache(t *testing.T) {
	r, old := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	r.WriteObject(context.Background(), "f", "from remote", time.Now().Add(-time.Hour))
	o, err := r.Fremote.NewObject(context.Background(), "f")
	require.NoError(t, err)
	late := lateFs{r.Fremote, make(chan struct{}), make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := New(ctx, late, old.opt, addVirtual)
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(o))
	_, err = item.WriteAt([]byte("FROM"), 0)
	require.NoError(t, err)
	item.completing = true // the close neither fetches nor queues
	require.NoError(t, item.Close(nil))
	item.completing, item.o = false, nil // as after a restart
	item.savedInfo = nil                 // as after a part was fetched
	stored := make(chan error, 1)
	go func() { stored <- item.store(ctx, nil) }()
	<-late.asked

	cancel()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		c.Wait()
	}()
	release := sync.OnceFunc(func() { close(late.gate) })
	select {
	case <-ended:
	case <-time.After(50 * time.Millisecond):
		release()
		<-ended
	}

	next, err := New(context.Background(), r.Fremote, old.opt, addVirtual)
	require.NoError(t, err)
	changed, _ := next.get("f")
	require.NoError(t, changed.Open(o))
	_, err = changed.WriteAt([]byte("REMOTE"), 5)
	require.NoError(t, err)
	require.NoError(t, changed.Close(nil))
	meta, err := os.ReadFile(next.toOSPathMeta("f"))
	require.NoError(t, err)
	release()
	require.ErrorIs(t, <-stored, context.Canceled)
	after, err := os.ReadFile(next.toOSPathMeta("f"))
	require.NoError(t, err)
	assert.Equal(t, string(meta), string(after), "the old upload replaced the metadata")
	next.Remove("f")
}

// With a full disk an upload that Wait waits for asks the cleaner for room, also
// when that has ended.
func TestKickAfterCleaner(t *testing.T) {
	_, old := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	opt := *old.opt
	opt.CachePollInterval = fs.Duration(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := New(ctx, old.fremote, &opt, addVirtual)
	require.NoError(t, err)
	c.KickCleaner()
	require.Eventually(t, func() bool { // the cleaner waits for the next kick
		c.kickerMu.Lock()
		defer c.kickerMu.Unlock()
		return !c.cleanerKicked
	}, 10*time.Second, time.Millisecond)
	c.kickerMu.Lock()
	c.mu.Lock()
	c.cleanerKicked, c.outOfSpace = true, true // a kick which the cleaner does not see any more
	c.mu.Unlock()
	c.kickerMu.Unlock()
	for _, when := range []string{"before the end", "after the end"} {
		kicked := make(chan struct{})
		go func() {
			defer close(kicked)
			c.KickCleaner()
		}()
		time.Sleep(10 * time.Millisecond)
		cancel()
		c.Wait()
		select {
		case <-kicked:
		case <-time.After(5 * time.Second):
			t.Fatalf("a kick %s waits for ever", when)
		}
	}
}
