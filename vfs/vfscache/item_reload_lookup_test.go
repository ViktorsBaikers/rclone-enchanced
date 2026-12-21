package vfscache

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lookupOutageFs fails destination lookups while down is set.
type lookupOutageFs struct {
	fs.Fs
	mu    sync.Mutex
	down  bool
	fails int
	puts  int
}

func (f *lookupOutageFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	f.mu.Lock()
	f.puts++
	f.mu.Unlock()
	return f.Fs.Put(ctx, in, src, options...)
}

func (f *lookupOutageFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	f.mu.Lock()
	down := f.down
	f.mu.Unlock()
	if down {
		f.mu.Lock()
		f.fails++
		f.mu.Unlock()
		return nil, errors.New("lookup outage")
	}
	return f.Fs.NewObject(ctx, remote)
}

func (f *lookupOutageFs) restore() {
	f.mu.Lock()
	f.down = false
	f.mu.Unlock()
}

// writeDirtyEntry writes data plus dirty metadata whose cached range is [0, cached).
func writeDirtyEntry(t *testing.T, c *Cache, name, data string, size, cached int64, fingerprint string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(c.root, 0o700))
	require.NoError(t, os.MkdirAll(c.metaRoot, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(c.root, name), []byte(data), 0o600))
	require.NoError(t, os.Truncate(filepath.Join(c.root, name), size))
	now := time.Now().UTC().Format(time.RFC3339Nano)
	meta := `{"ModTime":"` + now + `","ATime":"` + now + `","Size":` + strconv.FormatInt(size, 10) +
		`,"Rs":[{"Pos":0,"Size":` + strconv.FormatInt(cached, 10) + `}],"Fingerprint":"` + fingerprint + `","Dirty":true}`
	require.NoError(t, os.WriteFile(filepath.Join(c.metaRoot, name), []byte(meta), 0o600))
}

func newOutageCache(t *testing.T) (*fstest.Run, *Cache, *lookupOutageFs) {
	var f *lookupOutageFs
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs {
		f = &lookupOutageFs{Fs: inner}
		return f
	}, 10*time.Millisecond)
	f.mu.Lock()
	f.down = true
	f.mu.Unlock()
	return r, c, f
}

// A fully cached dirty file whose start-up lookup fails is listed and
// uploaded, as upstream does.
func TestItemReloadLookupErrorPresentUploads(t *testing.T) {
	r, c, _ := newOutageCache(t)
	writeDirtyEntry(t, c, "full.txt", "full bytes", 10, 10, "")
	require.NoError(t, c.reload(context.Background()))
	assert.Equal(t, []avInfo{{Remote: "full.txt", Size: 10}}, avInfos)
	require.Eventually(t, func() bool {
		_, err := r.Fremote.NewObject(context.Background(), "full.txt")
		return err == nil
	}, 10*time.Second, time.Millisecond)
	checkObject(t, r, "full.txt", "full bytes")
}

// A partially cached dirty file whose start-up lookup fails is listed, is not
// uploaded sparse while the lookup fails, and is uploaded complete once the
// lookup succeeds.
func TestItemReloadLookupErrorPartialRetries(t *testing.T) {
	r, c, f := newOutageCache(t)
	ctx := context.Background()
	r.WriteObject(ctx, "part.txt", "0123456789", time.Now())
	obj, err := r.Fremote.NewObject(ctx, "part.txt")
	require.NoError(t, err)
	fingerprint := fs.Fingerprint(ctx, obj, vfscommon.Opt.FastFingerprint)
	writeDirtyEntry(t, c, "part.txt", "ABCDE", 10, 5, fingerprint)
	require.NoError(t, c.reload(ctx))
	assert.Equal(t, []avInfo{{Remote: "part.txt", Size: 10}}, avInfos)
	item, found := c.get("part.txt")
	require.True(t, found)

	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.fails >= 3
	}, 20*time.Second, time.Millisecond)
	assert.True(t, item.IsDirty())
	checkObject(t, r, "part.txt", "0123456789")

	f.restore()
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "part.txt", "ABCDE56789")
}

// An open and close during the lookup outage queues the main write-back
// entry without a remote object. That store must not send the sparse file
// or mark the item clean; it completes once the lookup recovers.
func TestItemReloadLookupErrorPartialOpenCloseNotSentSparse(t *testing.T) {
	r, c, f := newOutageCache(t)
	ctx := context.Background()
	r.WriteObject(ctx, "part.txt", "0123456789", time.Now())
	obj, err := r.Fremote.NewObject(ctx, "part.txt")
	require.NoError(t, err)
	fingerprint := fs.Fingerprint(ctx, obj, vfscommon.Opt.FastFingerprint)
	writeDirtyEntry(t, c, "part.txt", "ABCDE", 10, 5, fingerprint)
	require.NoError(t, c.reload(ctx))
	item, found := c.get("part.txt")
	require.True(t, found)

	require.NoError(t, item.Open(nil))
	require.NoError(t, item.Close(nil))
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.fails >= 3 || f.puts > 0
	}, 20*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	f.mu.Lock()
	puts := f.puts
	f.mu.Unlock()
	assert.Zero(t, puts)
	assert.True(t, item.IsDirty())
	assert.Equal(t, []avInfo{{Remote: "part.txt", Size: 10}}, avInfos)
	checkObject(t, r, "part.txt", "0123456789")

	f.restore()
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "part.txt", "ABCDE56789")
}

// A new file (no remote fingerprint) with an application-written hole is
// uploaded as is, as upstream does: the hole is legitimately zeros.
func TestItemNewSparseFileUploads(t *testing.T) {
	r, c, _ := newOutageCache(t)
	writeDirtyEntry(t, c, "new.txt", "ABCDE", 10, 5, "")
	item, _ := c.get("new.txt")
	require.NoError(t, item.Open(nil))
	require.NoError(t, item.Close(nil))
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "new.txt", "ABCDE\x00\x00\x00\x00\x00")
}
