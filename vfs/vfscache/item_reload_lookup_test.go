package vfscache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
	mu      sync.Mutex
	down    bool
	fails   int
	puts    int
	lookups int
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
	f.lookups++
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
// uploaded once the remote can be compared again.
func TestItemReloadLookupErrorPresentUploads(t *testing.T) {
	r, c, f := newOutageCache(t)
	writeDirtyEntry(t, c, "full.txt", "full bytes", 10, 10, "")
	require.NoError(t, c.reload(context.Background()))
	assert.Equal(t, []avInfo{{Remote: "full.txt", Size: 10}}, avInfos.get())
	require.Eventually(t, func() bool {
		queue := c.writeback.Queue()
		return len(queue) == 1 && queue[0].Tries > 0
	}, 10*time.Second, time.Millisecond)
	_, puts := f.counts()
	assert.Zero(t, puts, "sent without knowing what the remote has")
	f.restore()
	require.Eventually(t, func() bool {
		_, err := r.Fremote.NewObject(context.Background(), "full.txt")
		return err == nil
	}, 10*time.Second, time.Millisecond)
	checkObject(t, r, "full.txt", "full bytes")
	// The clean-metadata save follows the upload; let it finish before TempDir cleanup.
	item, found := c.get("full.txt")
	require.True(t, found)
	require.Eventually(t, func() bool {
		uploading, queued := c.writeback.Stats()
		return !item.IsDirty() && uploading == 0 && queued == 0
	}, 10*time.Second, time.Millisecond)
}

// What another client stores is not replaced by an older change that waited in the
// cache, also if the start could not look for it or if it came after the start.
func TestNewerRemoteIsNotReplacedByWaitingFile(t *testing.T) {
	for _, down := range []bool{false, true} {
		for _, newer := range []bool{false, true} {
			t.Run(fmt.Sprintf("lookup fails at the start %v/newer version %v", down, newer), func(t *testing.T) {
				r, c, f := newOutageCache(t)
				ctx := context.Background()
				r.WriteObject(ctx, "full.txt", "the base", time.Now().Add(-100*time.Hour))
				base, err := f.Fs.NewObject(ctx, "full.txt")
				require.NoError(t, err)
				writeDirtyEntry(t, c, "full.txt", "my changes", 10, 10, fs.Fingerprint(ctx, base, false))
				if !down {
					f.restore()
				}
				c.writeback.Suspend()
				require.NoError(t, c.reload(ctx))
				if newer {
					r.WriteObject(ctx, "full.txt", "of another client", time.Now().Add(time.Hour))
				}
				f.restore()
				item, _ := c.get("full.txt")
				item.mu.Lock()
				item.compared = item.compared.Add(-compareAge) // the upload comes later
				item.mu.Unlock()
				c.writeback.Resume()
				require.Eventually(t, func() bool {
					uploading, queued := c.writeback.Stats()
					queue := c.writeback.Queue()
					return uploading == 0 && (queued == 0 || len(queue) == 1 && queue[0].Tries > 0 && !queue[0].Uploading)
				}, 10*time.Second, time.Millisecond)
				got, err := os.ReadFile(filepath.Join(r.Fremote.Root(), "full.txt"))
				require.NoError(t, err)
				if newer {
					assert.Equal(t, "of another client", string(got))
					assert.True(t, c.InConflict("full.txt"), "the changes are kept")
				} else {
					assert.Equal(t, "my changes", string(got))
				}
			})
		}
	}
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
	assert.Equal(t, []avInfo{{Remote: "part.txt", Size: 10}}, avInfos.get())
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
	assert.Equal(t, []avInfo{{Remote: "part.txt", Size: 10}}, avInfos.get())
	checkObject(t, r, "part.txt", "0123456789")

	f.restore()
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "part.txt", "ABCDE56789")
}

// A new file (no remote fingerprint) with an application-written hole is
// uploaded as is, as upstream does: the hole is legitimately zeros.
func TestItemNewSparseFileUploads(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	writeDirtyEntry(t, c, "new.txt", "ABCDE", 10, 10, "")
	item, _ := c.get("new.txt")
	require.NoError(t, item.Open(nil))
	require.NoError(t, item.Close(nil))
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "new.txt", "ABCDE\x00\x00\x00\x00\x00")
}

// lockedLog collects log output for counting lines.
type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLog) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return bytes.Count(l.buf.Bytes(), []byte(s))
}

func captureErrors(t *testing.T) *lockedLog {
	return captureLog(t, slog.LevelError)
}

const incompleteMsg = "cannot complete partially cached file"

func (f *lookupOutageFs) counts() (lookups, puts int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lookups, f.puts
}

// A partial dirty item renamed during a lookup outage has no remote object
// at its new name: it is never sent with zeros, stays dirty and listed, and
// logs once. Once the source appears at the new name it is completed.
func TestItemPartialRenamedDuringOutageNotSentSparse(t *testing.T) {
	logs := captureErrors(t)
	r, c, f := newOutageCache(t)
	ctx := context.Background()
	modTime := time.Now()
	r.WriteObject(ctx, "part.txt", "0123456789", modTime)
	obj, err := r.Fremote.NewObject(ctx, "part.txt")
	require.NoError(t, err)
	fingerprint := fs.Fingerprint(ctx, obj, vfscommon.Opt.FastFingerprint)
	writeDirtyEntry(t, c, "part.txt", "ABCDE", 10, 5, fingerprint)
	require.NoError(t, c.reload(ctx))
	require.NoError(t, c.Rename("part.txt", "moved.txt", nil))
	item, _ := c.get("moved.txt")
	f.restore()

	before, _ := f.counts()
	require.Eventually(t, func() bool {
		lookups, _ := f.counts()
		return lookups >= before+3 || !item.IsDirty()
	}, 20*time.Second, time.Millisecond)
	_, puts := f.counts()
	assert.Zero(t, puts)
	assert.True(t, item.IsDirty())
	assert.Contains(t, avInfos.get(), avInfo{Remote: "moved.txt", Size: 10})
	assert.Equal(t, 1, logs.count(incompleteMsg))
	_, err = r.Fremote.NewObject(ctx, "moved.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)

	r.WriteObject(ctx, "moved.txt", "0123456789", modTime)
	require.Eventually(t, func() bool { return !item.IsDirty() }, 30*time.Second, 5*time.Millisecond)
	checkObject(t, r, "moved.txt", "ABCDE56789")
}

// A partial dirty item whose remote object is confirmed absent is never
// sent with zeros and is kept dirty with one log line.
func TestItemPartialRemoteNotFoundKept(t *testing.T) {
	logs := captureErrors(t)
	_, c, f := newOutageCache(t)
	f.restore()
	writeDirtyEntry(t, c, "gone.txt", "ABCDE", 10, 5, "gone-fingerprint")
	require.NoError(t, c.reload(context.Background()))
	item, _ := c.get("gone.txt")
	require.Eventually(t, func() bool {
		lookups, _ := f.counts()
		return lookups >= 4 || !item.IsDirty()
	}, 20*time.Second, time.Millisecond)
	_, puts := f.counts()
	assert.Zero(t, puts)
	assert.True(t, item.IsDirty())
	assert.Equal(t, 1, logs.count(incompleteMsg))
	got, err := os.ReadFile(c.toOSPath("gone.txt"))
	require.NoError(t, err)
	assert.Equal(t, "ABCDE\x00\x00\x00\x00\x00", string(got))
}

// An upload which first has to fetch missing parts sends the file once, also
// without a write-back delay.
func TestItemCompletedUploadIsSentOnce(t *testing.T) {
	r, c, f := newOutageCache(t)
	c.opt.WriteBack = 0
	f.restore()
	ctx := context.Background()
	r.WriteObject(ctx, "part.txt", "0123456789", time.Now())
	obj, err := r.Fremote.NewObject(ctx, "part.txt")
	require.NoError(t, err)
	writeDirtyEntry(t, c, "part.txt", "ABCDE", 10, 5, fs.Fingerprint(ctx, obj, vfscommon.Opt.FastFingerprint))
	item, _ := c.get("part.txt")
	stored := 0
	require.NoError(t, item.store(ctx, func(fs.Object) { stored++ }))
	assert.Equal(t, 1, stored)
	_, puts := f.counts()
	assert.LessOrEqual(t, puts, 1)
	assert.False(t, item.IsDirty())
	checkObject(t, r, "part.txt", "ABCDE56789")
}

// A dirty file is listed also if it cannot be sent at the start.
func TestItemReloadListsHeldFile(t *testing.T) {
	for name, extra := range map[string]string{
		"cut off":          `,"CutOff":true,"SourceEnd":0`,
		"unreadable claim": `,"UploadGeneration":"g","UploadAdmission":{"Generation":"g","unknown":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { return &checkerFs{Fs: inner} }, 0)
			writeDirtyEntry(t, c, "held.txt", "held bytes", 10, 10, "")
			meta := filepath.Join(c.metaRoot, "held.txt")
			body, err := os.ReadFile(meta)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(meta, []byte(strings.TrimSuffix(string(body), "}")+extra+"}"), 0o600))
			require.NoError(t, c.reload(context.Background()))
			assert.Equal(t, []avInfo{{Remote: "held.txt", Size: 10}}, avInfos.get())
			item, found := c.get("held.txt")
			require.True(t, found)
			assert.True(t, item.IsDirty())
		})
	}
}

// checkerFs reads the stored admissions, as TelDrive does.
type checkerFs struct{ fs.Fs }

func (f *checkerFs) CheckUploadAdmission(context.Context, fs.Object, string) (bool, error) {
	return false, nil
}
