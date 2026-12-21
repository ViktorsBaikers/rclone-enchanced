package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// upstreamWritePath is the backend call sequence of writePathScenario recorded
// by running this recorder and scenario (without the guard variant) in an
// unmodified v1.76.1 checkout; five runs gave the same sequence.
var upstreamWritePath = []string{
	`List ""`,
	`Mkdir "dir"`,
	`List "dir"`,
	`Put "dir/a.txt" size=1000`,
	`Update "dir/a.txt" size=1000`,
	`Update "dir/a.txt" size=5`,
	`NewObject "dir/b.txt" err=true`,
	`Copy "dir/a.txt" "dir/b.txt"`,
	`Remove "dir/a.txt"`,
	`Remove "dir/b.txt"`,
}

type callRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *callRecorder) add(format string, args ...any) {
	r.mu.Lock()
	r.calls = append(r.calls, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *callRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// recordFs exposes only the mandatory fs.Fs methods, so VFS takes its
// generic paths, and records every remote call.
type recordFs struct {
	fs.Fs
	rec      *callRecorder
	features *fs.Features
}

func newRecordFs(ctx context.Context, t *testing.T, bucket string) *recordFs {
	inner, err := memory.NewFs(ctx, "record", bucket, configmap.Simple{})
	require.NoError(t, err)
	f := &recordFs{Fs: inner, rec: &callRecorder{}}
	f.features = (&fs.Features{}).Fill(ctx, f)
	return f
}

func (f *recordFs) Features() *fs.Features { return f.features }

func (f *recordFs) wrap(o fs.Object) fs.Object {
	if o == nil {
		return nil
	}
	return &recordObject{Object: o, f: f}
}

func (f *recordFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	f.rec.add("List %q", dir)
	entries, err := f.Fs.List(ctx, dir)
	for i, entry := range entries {
		if o, ok := entry.(fs.Object); ok {
			entries[i] = f.wrap(o)
		}
	}
	return entries, err
}

func (f *recordFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	f.rec.add("NewObject %q err=%v", remote, err != nil)
	return f.wrap(o), err
}

func (f *recordFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	f.rec.add("Put %q size=%d", src.Remote(), src.Size())
	o, err := f.Fs.Put(ctx, in, src, options...)
	return f.wrap(o), err
}

func (f *recordFs) Copy(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	f.rec.add("Copy %q %q", src.Remote(), remote)
	if o, ok := src.(*recordObject); ok {
		src = o.Object
	}
	o, err := f.Fs.Features().Copy(ctx, src, remote)
	return f.wrap(o), err
}

func (f *recordFs) Mkdir(ctx context.Context, dir string) error {
	f.rec.add("Mkdir %q", dir)
	return f.Fs.Mkdir(ctx, dir)
}

func (f *recordFs) Rmdir(ctx context.Context, dir string) error {
	f.rec.add("Rmdir %q", dir)
	return f.Fs.Rmdir(ctx, dir)
}

type recordObject struct {
	fs.Object
	f *recordFs
}

func (o *recordObject) Fs() fs.Info { return o.f }

func (o *recordObject) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	o.f.rec.add("Update %q size=%d", o.Remote(), src.Size())
	return o.Object.Update(ctx, in, src, options...)
}

func (o *recordObject) Remove(ctx context.Context) error {
	o.f.rec.add("Remove %q", o.Remote())
	return o.Object.Remove(ctx)
}

func (o *recordObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	o.f.rec.add("Open %q", o.Remote())
	return o.Object.Open(ctx, options...)
}

func waitWrittenBack(t *testing.T, v *VFS, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		stats := v.cache.Stats()
		return v.cache.DirtyItem(name) == nil && stats["uploadsQueued"] == 0 && stats["uploadsInProgress"] == 0
	}, 10*time.Second, time.Millisecond)
}

// writePathScenario creates, rewrites, truncates, renames and removes a file
// through a full-mode cache with asynchronous write-back, one step at a time.
func writePathScenario(t *testing.T, f fs.Fs) {
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(10 * time.Millisecond)
	opt.HandleCaching = 0
	opt.CachePollInterval = 0
	opt.PollInterval = 0
	opt.DirCacheTime = fs.Duration(time.Hour)
	v := New(context.Background(), f, &opt)
	defer func() {
		v.Shutdown()
		_ = v.CleanUp()
	}()

	require.NoError(t, v.Mkdir("dir", 0o777))
	write := func(flags int, off int64, data string) {
		h, err := v.OpenFile("dir/a.txt", flags, 0o666)
		require.NoError(t, err)
		_, err = h.WriteAt([]byte(data), off)
		require.NoError(t, err)
		require.NoError(t, h.Close())
		waitWrittenBack(t, v, "dir/a.txt")
	}
	write(os.O_CREATE|os.O_WRONLY, 0, string(make([]byte, 1000)))
	write(os.O_RDWR, 10, "middle")
	write(os.O_RDWR|os.O_TRUNC, 0, "short")
	require.NoError(t, v.Rename("dir/a.txt", "dir/b.txt"))
	require.NoError(t, v.Remove("dir/b.txt"))
}

// disabledGuardFs exposes the fork guard interface with the option off. Any
// guard call is recorded, so the sequence proves none happened.
type disabledGuardFs struct {
	*recordFs
}

func (f disabledGuardFs) GuardedWriteEnabled() bool { return false }

func (f disabledGuardFs) CaptureWriteDestination(ctx context.Context, remote string) (fs.GuardedWriteIntent, error) {
	f.rec.add("CaptureWriteDestination %q", remote)
	return fs.GuardedWriteIntent{}, errors.New("guard disabled")
}

func (f disabledGuardFs) ResolveGuardedParent(ctx context.Context, intent fs.GuardedWriteIntent) (fs.GuardedParent, error) {
	f.rec.add("ResolveGuardedParent")
	return fs.GuardedParent{}, errors.New("guard disabled")
}

func (f disabledGuardFs) VerifyGuardedOriginal(ctx context.Context, intent fs.GuardedWriteIntent, content io.Reader, size int64) (fs.ContentHash, error) {
	f.rec.add("VerifyGuardedOriginal")
	return fs.ContentHash{}, errors.New("guard disabled")
}

var _ fs.GuardedWriteFs = disabledGuardFs{}

// TestGuardedDisabledMatchesUpstreamWritePath proves that with guarded uploads
// off, the backend sees exactly the v1.76.1 call sequence for a VFS write path,
// whether or not the backend implements the fork guard interface.
func TestGuardedDisabledMatchesUpstreamWritePath(t *testing.T) {
	ctx := context.Background()
	plain := newRecordFs(ctx, t, "guard-disabled-plain")
	writePathScenario(t, plain)
	require.Equal(t, upstreamWritePath, plain.rec.snapshot(), "plain backend drifted from v1.76.1")

	guarded := disabledGuardFs{newRecordFs(ctx, t, "guard-disabled-guarded")}
	writePathScenario(t, guarded)
	require.Equal(t, upstreamWritePath, guarded.rec.snapshot(), "guard-capable backend with the option off drifted from v1.76.1")
}
