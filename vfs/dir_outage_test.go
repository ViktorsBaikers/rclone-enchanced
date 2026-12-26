package vfs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/mockdir"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type awayError bool

func (e awayError) Error() string      { return fmt.Sprintf("answer, server away: %v", bool(e)) }
func (e awayError) ServerIsAway() bool { return bool(e) }

// awayFs has the folder away, whose listing gives err, and the folder near.
type awayFs struct {
	fs.Fs
	err   atomic.Pointer[error]
	lists atomic.Int32 // of away
}

func (f *awayFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if dir == "" {
		return fs.DirEntries{mockdir.New("away"), mockdir.New("near")}, nil
	}
	if dir == "away" {
		f.lists.Add(1)
		if err := f.err.Load(); err != nil {
			select { // the backend repeats the request
			case <-time.After(4 * time.Second):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("list: %w", *err)
		}
	}
	return fs.DirEntries{mockobject.New(dir + "/film")}, nil
}

// inOutage runs fn in a bubble with a VFS on which the listing of dir gives err.
func inOutage(t *testing.T, err error, fn func(t *testing.T, f *awayFs, v *VFS, dir *Dir)) {
	synctest.Test(t, func(t *testing.T) {
		origin, newErr := mockfs.NewFs(t.Context(), "outage", "", nil)
		require.NoError(t, newErr)
		f := &awayFs{Fs: origin}
		f.err.Store(&err)
		opt := vfscommon.Opt
		opt.PollInterval = 0
		v := New(context.Background(), f, &opt)
		defer synctest.Wait()
		defer v.Shutdown()
		node, statErr := v.Stat("away")
		require.NoError(t, statErr)
		fn(t, f, v, node.(*Dir))
	})
}

// Plex deletes the films of a folder which gives an error during a scan, so
// its listing waits for a server that is away, and holds up nobody.
func TestListingOutlastsOutage(t *testing.T) {
	for _, err := range []error{awayError(true), syscall.ECONNREFUSED} {
		inOutage(t, err, func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			start := time.Now()
			var readers sync.WaitGroup
			for range 20 {
				readers.Go(func() {
					nodes, err := dir.ReadDirAll()
					assert.NoError(t, err)
					assert.Len(t, nodes, 1)
				})
			}
			for time.Since(start) < 100*time.Second {
				before := time.Now()
				_, err := v.ReadDir("near")
				require.NoError(t, err)
				_, err = v.Stat("near/film")
				require.NoError(t, err)
				_, err = v.ReadDir("")
				require.NoError(t, err)
				require.Zero(t, time.Since(before), "held up")
				time.Sleep(time.Second)
			}
			require.LessOrEqual(t, f.lists.Load(), int32(21), "readers share a request")
			_, err := v.Stat("away/film")
			require.Error(t, err, "a single lookup does not wait")
			f.err.Store(nil)
			lists := f.lists.Load()
			readers.Wait()
			require.LessOrEqual(t, f.lists.Load(), lists+2, "requests when the server is back")
			require.Less(t, time.Since(start), 112*time.Second)
		})
	}
}

// A program that opens, makes or renames a file gets an error from the lookup, so
// with TelDrive that waits too, but only for a server that is away.
func TestLookupOutlastsOutage(t *testing.T) {
	stat := func(ctx context.Context, dir *Dir) (time.Duration, error) {
		start := time.Now()
		_, err := dir.StatContext(ctx, "film")
		return time.Since(start), err
	}
	for _, away := range []error{awayError(true), syscall.ECONNREFUSED} {
		inOutage(t, away, func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			v.lookupOutage = lookupOutage
			var programs sync.WaitGroup
			for i := range 20 {
				time.Sleep(100 * time.Millisecond)
				programs.Go(func() {
					waited, err := stat(t.Context(), dir)
					assert.NoError(t, err)
					assert.InDelta(t, 42, waited.Seconds(), 5, i)
				})
			}
			time.Sleep(38 * time.Second)
			_, err := v.Stat("near/film")
			require.NoError(t, err)
			require.LessOrEqual(t, f.lists.Load(), int32(10), "programs share a request")
			f.err.Store(nil)
			programs.Wait()

			dir.ForgetAll()
			f.err.Store(&away)
			waited, err := stat(t.Context(), dir)
			require.ErrorIs(t, err, away)
			require.InDelta(t, lookupOutage.Seconds(), waited.Seconds(), 5)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			waited, err = stat(ctx, dir)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, 30*time.Second, waited)

			time.AfterFunc(20*time.Second, v.cancel)
			waited, err = stat(t.Context(), dir)
			require.Error(t, err)
			require.Equal(t, 20*time.Second, waited, "end of the mount")
		})
	}
	for _, answer := range []error{awayError(false), fs.ErrorPermissionDenied, errors.New("bad")} {
		inOutage(t, answer, func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			v.lookupOutage = lookupOutage
			waited, err := stat(t.Context(), dir)
			require.ErrorIs(t, err, answer)
			require.Equal(t, 4*time.Second, waited)
		})
	}
}

func TestListingWaitEnds(t *testing.T) {
	t.Run("long outage", func(t *testing.T) {
		inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			start := time.Now()
			_, err := dir.ReadDirAll()
			require.ErrorIs(t, err, awayError(true))
			require.InDelta(t, listOutage.Seconds(), time.Since(start).Seconds(), 5)
		})
	})
	t.Run("answer", func(t *testing.T) {
		for _, err := range []error{awayError(false), fs.ErrorPermissionDenied, errors.New("bad"), dircache.ErrNamespaceChanged} {
			inOutage(t, err, func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
				start := time.Now()
				_, got := dir.ReadDirAll()
				require.ErrorIs(t, got, err)
				require.Less(t, time.Since(start), 15*time.Second)
			})
		}
	})
	t.Run("events after the outage", func(t *testing.T) {
		inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			crossed := dircache.ErrNamespaceChanged
			time.AfterFunc(20*time.Second, func() { f.err.Store(&crossed) })
			time.AfterFunc(60*time.Second, func() { f.err.Store(nil) })
			nodes, err := dir.ReadDirAll()
			require.NoError(t, err)
			require.Len(t, nodes, 1)
		})
	})
	t.Run("events without end", func(t *testing.T) {
		inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			crossed := dircache.ErrNamespaceChanged
			time.AfterFunc(20*time.Second, func() { f.err.Store(&crossed) })
			start := time.Now()
			_, err := dir.ReadDirAll()
			require.ErrorIs(t, err, crossed)
			require.InDelta(t, listOutage.Seconds(), time.Since(start).Seconds(), 15)
		})
	})
	t.Run("reader gives up", func(t *testing.T) {
		inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			other := make(chan error, 1)
			go func() { _, err := dir.ReadDirAll(); other <- err }()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			start := time.Now()
			_, err := dir.ReadDirAllContext(ctx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, 30*time.Second, time.Since(start))
			f.err.Store(nil)
			require.NoError(t, <-other)
		})
	})
	t.Run("signal during a listing", func(t *testing.T) {
		inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			f.err.Store(nil)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			nodes, err := dir.ReadDirAllContext(ctx)
			require.NoError(t, err)
			require.Len(t, nodes, 1)
		})
	})
	t.Run("end of the mount", func(t *testing.T) {
		inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
			time.AfterFunc(20*time.Second, v.cancel)
			start := time.Now()
			_, err := dir.ReadDirAll()
			require.Error(t, err)
			require.Equal(t, 20*time.Second, time.Since(start))
		})
	})
}

// A proxy answers 404 while TelDrive restarts. That says nothing about a folder
// or a file, but a 404 of TelDrive itself is final.
func TestB3VFSListingProxy404(t *testing.T) {
	c := new(b3VFSCatalog)
	c.replace(b3VFSNestedRows(false)...)
	var proxy atomic.Bool
	f, _ := b3VFSBackend(t, "", func(w http.ResponseWriter, r *http.Request) {
		if proxy.Load() {
			http.NotFound(w, r)
			return
		}
		c.serve(w, r)
	})
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	node, err := v.Stat("a")
	require.NoError(t, err)
	dir := node.(*Dir)

	v.lookupOutage = 0 // for the error without a wait of a minute
	proxy.Store(true)
	_, err = v.Stat("a/b")
	require.Error(t, err)
	require.NotErrorIs(t, err, ENOENT)
	time.AfterFunc(4*time.Second, func() { proxy.Store(false) })
	nodes, err := dir.ReadDirAll()
	require.NoError(t, err)
	require.NotEmpty(t, nodes)

	dir.ForgetAll()
	c.fail(b3A, http.StatusNotFound)
	start := time.Now()
	_, err = dir.ReadDirAll()
	require.Error(t, err)
	require.Less(t, time.Since(start), 10*time.Second)
}

// With TelDrive only 502, 503 and 504 mean that the server is away.
func TestB3VFSListingOutage(t *testing.T) {
	for status, waits := range map[int]bool{401: false, 403: false, 404: false, 500: false, 502: true, 503: true, 504: true} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			c := new(b3VFSCatalog)
			c.replace(b3VFSNestedRows(false)...)
			f, _ := b3VFSBackend(t, "", c.serve)
			v := b3VFSNew(t, f, vfscommon.CacheModeOff)
			dir, err := v.Stat("a")
			require.NoError(t, err)
			c.fail(b3A, status)
			back := time.AfterFunc(4*time.Second, func() { c.fail("", 0) })
			defer back.Stop()
			lookup := make(chan error, 1)
			go func() { _, err := v.Stat("a/b"); lookup <- err }()
			nodes, err := dir.(*Dir).ReadDirAll()
			looked := <-lookup
			require.Equal(t, waits, looked == nil, "lookup: %v", looked)
			if waits {
				require.NoError(t, err)
				require.NotEmpty(t, nodes)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// The cache adds each file that waits for its upload before there is a mount.
func TestAddVirtualDoesNotWaitForAnOutage(t *testing.T) {
	inOutage(t, awayError(true), func(t *testing.T, f *awayFs, v *VFS, dir *Dir) {
		f.Features().CanHaveEmptyDirectories = true
		v.lookupOutage = lookupOutage
		start := time.Now()
		for _, name := range []string{"away/season/a", "away/season/b", "away/season/c"} {
			require.Error(t, v.AddVirtual(name, 1, false))
		}
		require.LessOrEqual(t, time.Since(start), 12*time.Second)
	})
}
