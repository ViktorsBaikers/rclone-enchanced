package vfs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// The first connection of the change events makes every listing stale that was
// asked for before it, so the refresh at the start begins after it.
func TestRefreshAtStart(t *testing.T) {
	vfscommon.Opt.Refresh = true
	t.Cleanup(func() { vfscommon.Opt.Refresh = false })
	c := new(b3VFSCatalog)
	c.replace(b3VFSNestedRows(false)...)
	f, streams := b3VFSBackend(t, "", c.serve)
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	s := b3VFSNext(t, streams, "")
	time.Sleep(50 * time.Millisecond) // a refresh that does not wait has its listing by now
	c.replace(b3VFSNestedRows(true)...)
	s.send(t, b3VFSReady("baseline", 10))
	require.Eventually(t, func() bool {
		v.namespace.mu.Lock()
		defer v.namespace.mu.Unlock()
		return v.namespace.listed["a/b"] != 0
	}, 5*time.Second, time.Millisecond, "the refresh failed")
	b3VFSID(t, v, "a/new-a", b3NewA)
	b3VFSID(t, v, "a/b/new-b", b3NewB)
	require.Equal(t, 1, c.count(), "requests")
}

// A refresh crossed by a change is made again and loses no change.
func TestRefreshCrossedByChange(t *testing.T) {
	root := b3VFSNestedRows(false)[:2]
	oldA, newA := b3VFSLocation(b3A, "old-a"), b3VFSLocation(b3A, "new-a")
	for _, tc := range []struct {
		name  string
		rows  []api.FileInfo // after the change
		event string         // empty is a stream that starts anew
		want  []string       // in a
	}{
		{"create", append(b3VFSNestedRows(false), b3VFSRow(b3NewA, b3A, "new-a", "file")),
			b3VFSChange(11, "file.created", b3NewA, "file", "", newA), []string{"b", "new-a", "old-a"}},
		{"rename", append(root[:2:2], b3VFSRow(b3OldA, b3A, "new-a", "file")),
			b3VFSChange(11, "file.updated", b3OldA, "file", oldA, newA), []string{"b", "new-a"}},
		{"rename folder", append(root[:1:1], b3VFSRow(b3B, b3A, "c", "folder")),
			b3VFSChange(11, "file.updated", b3B, "folder", b3VFSLocation(b3A, "b"), b3VFSLocation(b3A, "c")), []string{"c"}},
		{"delete", root, b3VFSChange(11, "file.trashed", b3OldA, "file", oldA, ""), []string{"b"}},
		{"new start of the stream", b3VFSNestedRows(true), "", []string{"b", "new-a"}},
	} {
		for _, how := range []string{"start", "rc recursive", "rc"} {
			t.Run(tc.name+"/"+how, func(t *testing.T) {
				c := new(b3VFSCatalog)
				c.replace(b3VFSNestedRows(false)...)
				f, streams := b3VFSBackend(t, "", c.serve)
				v := b3VFSNew(t, f, vfscommon.CacheModeOff)
				s := b3VFSStart(t, streams)
				s.send(t, b3VFSReady("replay", 10))
				dir := ""
				if how == "rc" {
					b3VFSID(t, v, "a", b3A)
					dir = b3A
				}
				before := c.count()
				gate, release := b3VFSGate(t, dir, how != "rc")
				c.mu.Lock()
				c.gate = gate
				c.mu.Unlock()
				result := make(chan error, 1)
				go func() {
					if how == "start" {
						result <- v.root.refreshTree()
						return
					}
					in := rc.Params{"fs": fs.ConfigString(f), "recursive": fmt.Sprint(how != "rc")}
					if how == "rc" {
						in["dir"] = "a"
					}
					out, err := rc.Calls.Get("vfs/refresh").Fn(t.Context(), in)
					for _, answer := range out["result"].(map[string]string) {
						if err == nil && answer != "OK" {
							err = fmt.Errorf("%s", answer)
						}
					}
					result <- err
				}()
				b3VFSReceive(t, gate.entered)
				c.replace(tc.rows...)
				if tc.event != "" {
					b3VFSApply(t, s, streams, 11, tc.event)
				} else {
					s.send(t, "event: sync.required\ndata: {\"reason\":\"cursor_expired\"}\n\n")
					b3VFSApply(t, b3VFSNext(t, streams, ""), streams, 20, b3VFSReady("baseline", 20))
				}
				release()
				require.NoError(t, b3VFSReceive(t, result))
				require.LessOrEqual(t, c.count()-before, 4, "requests")
				infos, err := v.ReadDir("a")
				require.NoError(t, err)
				var names []string
				for _, info := range infos {
					names = append(names, info.Name())
				}
				require.Equal(t, tc.want, names)
			})
		}
	}
}

// While a refresh runs, a film opens without waiting for it, and a walk of the
// tree does not ask for every folder itself.
func TestReadersDuringRefresh(t *testing.T) {
	const folders = 100
	var rows []api.FileInfo
	for i := range folders {
		rows = append(rows, b3VFSRow(b3VFSResource(i), "", fmt.Sprintf("d%02d", i), "folder"),
			b3VFSRow(b3VFSResource(1000+i), b3VFSResource(i), "film", "file"))
	}
	c := new(b3VFSCatalog)
	c.replace(rows...)
	f, streams := b3VFSBackend(t, "", c.serve)
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	b3VFSStart(t, streams).send(t, b3VFSReady("replay", 10))
	gate, release := b3VFSGate(t, "", true)
	c.gate = gate
	result := make(chan error, 1)
	go func() { result <- v.root.refreshTree() }()
	b3VFSReceive(t, gate.entered)

	b3VFSID(t, v, "d00/film", b3VFSResource(1000)) // the refresh hangs and this returns

	time.AfterFunc(300*time.Millisecond, release)
	for i := range folders {
		b3VFSID(t, v, fmt.Sprintf("d%02d/film", i), b3VFSResource(1000+i))
	}
	require.NoError(t, b3VFSReceive(t, result))
	require.Less(t, c.count(), folders/2, "requests")
}

func rootFresh(v *VFS) bool {
	v.root.mu.RLock()
	defer v.root.mu.RUnlock()
	_, stale, _ := v.root._readState(time.Now())
	return !stale
}

// Everything that is stale at once is read at once again: after a new start of
// the stream, or after an event in a folder nobody has listed. A short break of
// the connection makes nothing stale and costs no request.
func TestRefreshAfterReset(t *testing.T) {
	c := new(b3VFSCatalog)
	c.replace(b3VFSNestedRows(false)...)
	f, streams := b3VFSBackend(t, "", c.serve)
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	s := b3VFSStart(t, streams)
	go v.refresh(0)
	refreshed := func(requests int) {
		t.Helper()
		require.Eventually(t, func() bool {
			return c.count() == requests && rootFresh(v)
		}, 5*time.Second, time.Millisecond, "refresh %d", requests)
	}
	refreshed(1)

	s = b3VFSApply(t, s, streams, 11, b3VFSReady("replay", 10)+b3VFSChange(11, "file.updated", b3OldA, "file", b3VFSLocation(b3A, "old-a"), b3VFSLocation(b3A, "new-a")))
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 1, c.count(), "requests after a short break")

	c.replace(b3VFSNestedRows(true)...)
	s.send(t, "event: sync.required\ndata: {\"reason\":\"cursor_expired\"}\n\n")
	s = b3VFSApply(t, b3VFSNext(t, streams, ""), streams, 20, b3VFSReady("baseline", 20))
	refreshed(2)
	b3VFSID(t, v, "a/new-a", b3NewA)
	b3VFSID(t, v, "a/b/new-b", b3NewB)

	b3VFSApply(t, s, streams, 21, b3VFSReady("replay", 20)+b3VFSChange(21, "file.created", b3OldA, "file", "", b3VFSLocation(b3VFSResource(77), "x")))
	refreshed(3)
	b3VFSID(t, v, "a/b/new-b", b3NewB)
	require.Equal(t, 3, c.count(), "requests")
}

// Changes outside the mounted folder cost a mount of a subfolder no request.
func TestRefreshOutsideMount(t *testing.T) {
	c := new(b3VFSCatalog)
	c.replace(b3VFSNestedRows(false)...)
	f, streams := b3VFSBackend(t, "a", c.serve)
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	s := b3VFSStart(t, streams)
	go v.refresh(0)
	require.Eventually(t, func() bool { return rootFresh(v) }, 5*time.Second, time.Millisecond)
	before := c.count()
	frames := b3VFSReady("replay", 10)
	for i := range 20 {
		frames += b3VFSChange(11+i, "file.created", b3VFSResource(100+i), "file", "", b3VFSLocation(b3VFSResource(77), fmt.Sprint(i)))
	}
	b3VFSApply(t, s, streams, 30, frames)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, before, c.count(), "requests")
	require.True(t, rootFresh(v))
}

// A refresh that failed because of changes is made again later.
func TestRefreshAfterFailure(t *testing.T) {
	c := new(b3VFSCatalog)
	c.replace(b3VFSNestedRows(false)...)
	var mounted atomic.Pointer[VFS]
	f, streams := b3VFSBackend(t, "", func(w http.ResponseWriter, r *http.Request) {
		c.serve(w, r)
		if c.count() <= refreshTries {
			_ = mounted.Load().namespace.invalidate(fs.ChangeScope{Parents: []string{"a"}})
		}
	})
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	mounted.Store(v)
	v.dirReadWait = func(time.Duration) {}
	b3VFSStart(t, streams)
	go v.refresh(time.Millisecond)
	require.Eventually(t, func() bool { return rootFresh(v) }, 5*time.Second, time.Millisecond)
	require.Equal(t, refreshTries+1, c.count(), "requests")
}

// Several changes in a row, as when a season arrives, do not end a refresh, and
// a folder that never stops changing does.
func TestRefreshTries(t *testing.T) {
	c := new(b3VFSCatalog)
	f, _ := b3VFSBackend(t, "", c.serve)
	v := b3VFSNew(t, f, vfscommon.CacheModeOff)
	v.dirReadWait = func(time.Duration) {}
	for _, crossed := range []int{0, refreshTries - 1, refreshTries} {
		tries := 0
		err := v.root.refresh(func() error {
			if tries++; tries <= crossed {
				return errDirReadInvalidated
			}
			return nil
		})
		require.Equal(t, crossed == refreshTries, err != nil)
		require.Equal(t, min(crossed+1, refreshTries), tries)
	}
}

// A refresh that failed for any reason is made again, with pauses that grow to
// half an hour, and a reset that crosses a listing does not cause another one.
func TestRefreshPauses(t *testing.T) {
	for _, tc := range []struct {
		name string
		list func(v *VFS, request int) error
		want []int // minutes at which it asks the remote
	}{
		{"crossed", func(*VFS, int) error { return errDirReadInvalidated }, []int{0, 2, 6, 14, 30, 60, 90, 120}},
		{"failed", func(*VFS, int) error { return errors.New("failed") }, []int{0, 2, 6, 14, 30, 60, 90, 120}},
		{"failed twice", func(_ *VFS, request int) error {
			if request < 3 {
				return errors.New("failed")
			}
			return nil
		}, []int{0, 2, 6}},
		{"server away", func(_ *VFS, request int) error {
			if request < 6 {
				return awayError(true)
			}
			return nil
		}, []int{0, 1, 2, 3, 4, 5}},
		{"reset during a listing", func(v *VFS, request int) error {
			if request == 1 {
				return v.namespace.invalidate(fs.ChangeScope{All: true})
			}
			return nil
		}, []int{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inner, err := mockfs.NewFs(t.Context(), "mock", "", nil)
				require.NoError(t, err)
				f := &lateListFs{Fs: inner}
				var v *VFS
				var asked []int
				requests := 0
				start := time.Now()
				f.features.ListR = func(context.Context, string, fs.ListRCallback) error {
					if minute := int(time.Since(start).Minutes()); !slices.Contains(asked, minute) {
						asked = append(asked, minute)
					}
					requests++
					return tc.list(v, requests)
				}
				f.features.ScopedChangeNotify = func(_ context.Context, _ func(fs.ChangeScope) error, poll <-chan time.Duration) {
					go func() { <-poll }()
				}
				opt := vfscommon.Opt
				opt.PollInterval = 0
				v = New(t.Context(), f, &opt)
				defer v.Shutdown()
				go v.refresh(refreshPause)
				time.Sleep(125 * time.Minute)
				synctest.Wait()
				require.Equal(t, tc.want, asked)
			})
		})
	}
}
