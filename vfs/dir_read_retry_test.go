package vfs

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// A read of directory a that races with a file event in the unrelated
// directory other succeeds without a restart, through readdir and lookup.
func TestDirReadIgnoresUnrelatedEvent(t *testing.T) {
	for _, op := range []string{"readdir", "stat"} {
		t.Run(op, func(t *testing.T) {
			c := new(b3VFSCatalog)
			c.replace(
				b3VFSRow(b3A, "", "a", "folder"),
				b3VFSRow(b3Other, "", "other", "folder"),
				b3VFSRow(b3Child, b3A, "one", "file"),
			)
			f, streams := b3VFSBackend(t, "", c.serve)
			v := b3VFSNew(t, f, vfscommon.CacheModeOff)
			s := b3VFSStart(t, streams)
			s.send(t, b3VFSReady("replay", 10))
			b3VFSID(t, v, "a", b3A)
			b3VFSID(t, v, "other", b3Other)
			gate, release := b3VFSGate(t, b3A, false)
			c.mu.Lock()
			c.gate = gate
			c.mu.Unlock()

			result := make(chan error, 1)
			go func() {
				if op == "readdir" {
					items, err := v.ReadDir("a")
					if err == nil && (len(items) != 1 || items[0].Name() != "one") {
						t.Errorf("unexpected listing %v", items)
					}
					result <- err
					return
				}
				node, err := v.Stat("a/one")
				if err == nil && node.DirEntry().(fs.IDer).ID() != b3Child {
					t.Errorf("unexpected node %v", node)
				}
				result <- err
			}()
			b3VFSReceive(t, gate.entered)
			b3VFSApply(t, s, streams, 11, b3VFSChange(11, "file.created", b3Ghost, "file", "", b3VFSLocation(b3Other, "new")))
			release()
			require.NoError(t, b3VFSReceive(t, result))
			require.Equal(t, 1, c.requested(b3A))
		})
	}
}

// churnFs fails every listing of a with ErrNamespaceChanged.
type churnFs struct {
	fs.Fs
	features fs.Features
	lists    atomic.Int32
}

func (f *churnFs) Features() *fs.Features { return &f.features }

func (f *churnFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if dir == "a" {
		f.lists.Add(1)
		return nil, dircache.ErrNamespaceChanged
	}
	return f.Fs.List(ctx, dir)
}

// Under an event on every attempt the read retries a bounded number of
// times and then fails.
func TestDirReadBoundedUnderChurn(t *testing.T) {
	for _, op := range []string{"readdir", "stat"} {
		t.Run(op, func(t *testing.T) {
			c := new(b3VFSCatalog)
			c.replace(b3VFSRow(b3A, "", "a", "folder"), b3VFSRow(b3Child, b3A, "one", "file"))
			origin, _ := b3VFSBackend(t, "", c.serve)
			f := &churnFs{Fs: origin, features: *origin.Features()}
			f.features.ListP, f.features.ListR = nil, nil
			f.features.ScopedChangeNotify, f.features.ChangeNotify = nil, nil
			v := b3VFSNew(t, f, vfscommon.CacheModeOff)
			var waits []time.Duration
			v.dirReadWait = func(d time.Duration) { waits = append(waits, d) }
			_, err := v.Stat("a")
			require.NoError(t, err)
			if op == "readdir" {
				_, err = v.ReadDir("a")
			} else {
				_, err = v.Stat("a/one")
			}
			require.Error(t, err)
			require.EqualValues(t, maxDirReadRetries, f.lists.Load())
			require.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, waits)
		})
	}
}
