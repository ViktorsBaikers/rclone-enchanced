package vfs

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// version is the content number n of a file. Its length tells versions apart.
func version(n int) string {
	return strings.Repeat(fmt.Sprintf("%07d\n", n), n%40+1)
}

// whileReading runs change for each of n rounds while others open the names,
// both by name and by the file which had it before, as a kernel does. What they
// read has to be one of the versions.
func whileReading(t *testing.T, v *VFS, n int, names []string, mayMiss bool, change func(i int)) {
	var done atomic.Bool
	var wg sync.WaitGroup
	check := func(body []byte, err error) {
		if mayMiss && os.IsNotExist(err) {
			return
		}
		if !assert.NoError(t, err) {
			done.Store(true)
			return
		}
		var got int
		_, err = fmt.Sscanf(string(body), "%d", &got)
		if err != nil || version(got) != string(body) {
			t.Errorf("read %d bytes which are no version: %.20q", len(body), body)
			done.Store(true)
		}
	}
	for range 2 {
		for _, name := range names {
			wg.Go(func() {
				for !done.Load() {
					check(v.ReadFile(name))
				}
			})
			wg.Go(func() {
				for !done.Load() {
					node, err := v.Stat(name)
					if err != nil {
						continue
					}
					h, err := node.Open(os.O_RDONLY)
					if err == ESTALE {
						continue
					}
					if !assert.NoError(t, err) {
						return
					}
					buf := make([]byte, 1000)
					n, err := h.ReadAt(buf, 0)
					if n > 0 {
						err = nil
					}
					check(buf[:n], err)
					assert.NoError(t, h.Close())
				}
			})
		}
	}
	for i := 1; i <= n && !done.Load(); i++ {
		change(i)
	}
	done.Store(true)
	wg.Wait()
}

// checkEverywhere checks what name has now, after a restart and on the remote.
func checkEverywhere(t *testing.T, v *VFS, name, want string) {
	t.Helper()
	got, err := v.ReadFile(name)
	require.NoError(t, err)
	assert.Equal(t, want, string(got))
	opt := v.Opt
	opt.DirCacheTime++ // or New returns v again
	restarted := New(context.Background(), v.f, &opt)
	got, err = restarted.ReadFile(name)
	assert.NoError(t, err)
	assert.Equal(t, want, string(got), "after a restart")
	restarted.Shutdown()
	uploadNow(t, v)
	o, err := v.f.NewObject(context.Background(), name)
	require.NoError(t, err)
	assert.Equal(t, int64(len(want)), o.Size())
}

// Programs which open a file while it is replaced get the old or the new
// version, and the new one is never lost.
func TestOpenWhileReplacing(t *testing.T) {
	for _, target := range []string{"new", "remote"} {
		t.Run(target, func(t *testing.T) {
			r, v := newWriteBackVFS(t)
			if target == "remote" {
				putRemote(t, r, "f", version(0))
			} else {
				writeString(t, v, "f", version(0))
			}
			last := 0
			whileReading(t, v, 300, []string{"f"}, false, func(i int) {
				writeString(t, v, "t", version(i))
				require.NoError(t, v.Rename("t", "f"))
				last = i
			})
			checkEverywhere(t, v, "f", version(last))
			_, err := v.Stat("t")
			assert.ErrorIs(t, err, ENOENT)
		})
	}
}

// Files which exist only in the cache follow their directory while programs
// open them under both names.
func TestOpenWhileRenamingDirectory(t *testing.T) {
	_, v := newWriteBackVFS(t)
	require.NoError(t, v.Mkdir("a", 0o700))
	names := []string{"a", "b"}
	for i := range 5 {
		writeString(t, v, fmt.Sprintf("a/f%d", i), version(i))
	}
	last := "a"
	whileReading(t, v, 100, []string{"a/f3", "b/f3"}, true, func(i int) {
		require.NoError(t, v.Rename(names[(i+1)%2], names[i%2]))
		last = names[i%2]
	})
	for i := range 5 {
		checkEverywhere(t, v, fmt.Sprintf("%s/f%d", last, i), version(i))
	}
	uploadNow(t, v)
	entries, err := v.ReadDir("/")
	require.NoError(t, err)
	assert.Len(t, entries, 1)
}

// A file which is created while the old one of its name is removed stays.
func TestCreateWhileRemoving(t *testing.T) {
	_, v := newWriteBackVFS(t)
	writeString(t, v, "f", version(0))
	last := 0
	whileReading(t, v, 200, []string{"f"}, true, func(i int) {
		var wg sync.WaitGroup
		wg.Go(func() { _ = v.Remove("f") })
		writeString(t, v, "t", version(i))
		require.NoError(t, v.Rename("t", "f"))
		wg.Wait()
		if _, err := v.Stat("f"); os.IsNotExist(err) {
			// The new file was removed. Written in place, it would be empty for a moment.
			writeString(t, v, "t", version(i))
			require.NoError(t, v.Rename("t", "f"))
		}
		last = i
	})
	checkEverywhere(t, v, "f", version(last))
}
