package vfs

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A file that is forgotten and just then looked at by somebody else stays one
// file: with a second one its handles would write to the name from before the
// directory moved.
func TestForgetWhileFileIsBusy(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	node, err := v.Stat("a/f")
	require.NoError(t, err)
	h, err := node.Open(os.O_RDWR)
	require.NoError(t, err)
	v.root.ForgetAll()
	file := node.(*File)
	file.mu.RLock() // as Size does
	listed := make(chan error)
	go func() {
		_, err := v.ReadDir("a")
		listed <- err
	}()
	select {
	case err = <-listed:
		file.mu.RUnlock()
	case <-time.After(100 * time.Millisecond):
		file.mu.RUnlock()
		err = <-listed
	}
	require.NoError(t, err)
	again, err := v.Stat("a/f")
	require.NoError(t, err)
	assert.True(t, node == again, "a second file for one name")

	require.NoError(t, v.Rename("a", "b"))
	_, err = h.WriteAt([]byte("B"), 1)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	uploadNow(t, v)
	assert.Equal(t, "0B23456789", getRemote(t, r, "b/f"))
	_, err = r.Fremote.NewObject(t.Context(), "a/f")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
}

// A listing during the move of a directory doesn't find it, or finds it
// empty. What is in it still goes with it.
func TestListingDuringDirRename(t *testing.T) {
	for _, test := range []struct{ forget, empty bool }{{}, {forget: true}, {empty: true}, {true, true}} {
		t.Run(fmt.Sprintf("%+v", test), func(t *testing.T) {
			r, f, v := newHookVFS(t)
			putRemote(t, r, "a/f", "0123456789")
			putRemote(t, r, "a/sub/f", "0123456789")
			var nodes []Node
			for _, name := range []string{"a", "a/f", "a/sub/f"} {
				node, err := v.Stat(name)
				require.NoError(t, err)
				nodes = append(nodes, node)
			}
			f.hook = func(ctx context.Context, op, remote string) error {
				if op == "dirmoved" {
					if test.forget {
						v.root.ForgetAll()
					}
					dir := nodes[0].(*Dir)
					if test.empty {
						dir.mu.Lock()
						defer dir.mu.Unlock()
						return dir._readDirFromEntries(nil, nil, time.Now(), 0)
					}
					_ = dir.readDir()
				}
				return nil
			}
			require.NoError(t, v.Rename("a", "b"))
			for i, name := range []string{"b/f", "b/sub/f"} {
				node := nodes[i+1]
				assert.Equal(t, name, node.Path())
				h, err := node.Open(os.O_RDWR)
				require.NoError(t, err)
				_, err = h.WriteAt([]byte("B"), 1)
				require.NoError(t, err)
				require.NoError(t, h.Close())
			}
			uploadNow(t, v)
			assert.Equal(t, "0B23456789", getRemote(t, r, "b/f"))
			assert.Equal(t, "0B23456789", getRemote(t, r, "b/sub/f"))
			runtime.KeepAlive(nodes)
		})
	}
}

// A listing from before the move of a directory does not give it its old entry
// back.
func TestOldListingAfterDirRename(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	node, err := v.Stat("a")
	require.NoError(t, err)
	dir := node.(*Dir)
	entries := fs.DirEntries{dir.DirEntry()}
	require.NoError(t, v.Rename("a", "b"))
	v.root.mu.Lock()
	v.root.items["a"], v.root.own = dir, nil // as before Rename shows the move
	err = v.root._readDirFromEntries(entries, nil, time.Now(), 0)
	v.root.mu.Unlock()
	require.NoError(t, err)
	assert.Equal(t, "b", dir.DirEntry().Remote())
}

// A file that was replaced on the remote shows its new size when it is open for
// writing.
func TestSizeOfReplacedFileOpenToWrite(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "f", "old")
	node, err := v.Stat("f")
	require.NoError(t, err)
	putRemote(t, r, "f", "new content")
	v.root.ForgetAll()
	h, err := v.OpenFile("f", os.O_RDWR, 0)
	require.NoError(t, err)
	fi, err := h.Stat()
	require.NoError(t, err)
	assert.Equal(t, int64(11), fi.Size())
	require.NoError(t, h.Close())
	runtime.KeepAlive(node)
}

// Files with unsent changes are renamed in a directory while that moves. Each of
// the two keeps files back that the other one wants.
func TestFileRenameDuringDirRename(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	const n = 8 // the order in which the directory takes its files is random
	for i := range n {
		writeString(t, v, fmt.Sprintf("a/new%d", i), "old")
	}
	var renames sync.WaitGroup
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmove" {
			for i := range n {
				writeString(t, v, fmt.Sprintf("a/a%d", i), fmt.Sprint("changed ", i))
				renames.Go(func() { _ = v.Rename(fmt.Sprintf("a/a%d", i), fmt.Sprintf("a/new%d", i)) })
			}
			time.Sleep(200 * time.Millisecond)
		}
		return nil
	}
	done := make(chan error)
	go func() {
		err := v.Rename("a", "b")
		renames.Wait()
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("the renames wait for each other")
	}
	found := map[string]int{}
	for _, dir := range []string{"a", "b"} {
		entries, _ := v.ReadDir(dir)
		for _, entry := range entries {
			b, err := v.ReadFile(dir + "/" + entry.Name())
			assert.NoError(t, err)
			t.Log(dir, entry.Name(), string(b))
			found[string(b)]++
		}
	}
	for i := range n {
		assert.Equal(t, 1, found[fmt.Sprint("changed ", i)])
	}
}

// A directory which another rename has just taken out of a directory stays where
// that one put it.
func TestDirRenameLeavesMovedDir(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "a/c/f", "0123456789")
	putRemote(t, r, "b/f", "0123456789")
	node, err := v.Stat("a/c/f")
	require.NoError(t, err)
	c, err := v.Stat("a/c")
	require.NoError(t, err)
	b, err := v.Stat("b")
	require.NoError(t, err)
	// Dir.Rename up to the point where a still has it
	require.NoError(t, c.(*Dir).rename(b.(*Dir), fs.NewDir("b/moved", time.Now()), nil))
	require.NoError(t, v.Rename("a", "z"))
	assert.Equal(t, "b/moved", c.Path())
	assert.Equal(t, "b/moved/f", node.Path())
	b.(*Dir).mu.Lock()
	assert.NotContains(t, b.(*Dir).items, "c")
	b.(*Dir).mu.Unlock()
}

// A file whose time is set while its directory is forgotten and read again stays
// visible.
func TestSetModTimeWhileForgotten(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	node, err := v.Stat("a/f")
	require.NoError(t, err)
	listing, release := make(chan struct{}), make(chan struct{})
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "list" && remote == "a" {
			close(listing)
			<-release
		}
		return nil
	}
	v.root.ForgetAll()
	listed := make(chan error)
	go func() {
		_, err := v.ReadDir("a")
		listed <- err
	}()
	<-listing
	require.NoError(t, node.SetModTime(t1))
	f.hook = nil
	close(release)
	require.NoError(t, <-listed)
	_, err = v.Stat("a/f")
	assert.NoError(t, err)
}

// A listing from before a new time does not take the file from a reader and give
// it its old time back, also where only the time tells two versions apart.
func TestReaderKeepsFileAtNewTime(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "f", "0123456789")
	h, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	_, err = h.ReadAt(make([]byte, 3), 0)
	require.NoError(t, err)
	file := h.Node().(*File)
	started := time.Now()
	entries, err := r.Fremote.List(t.Context(), "")
	require.NoError(t, err)
	file.mu.Lock()
	file.pendingModTime = t1
	file.o = &listDuringSetModTime{Object: file.o, merge: func() {
		v.root.mu.Lock()
		defer v.root.mu.Unlock()
		assert.NoError(t, v.root._readDirFromEntries(entries, nil, started, 0))
	}}
	require.NoError(t, file._applyPendingModTime())
	file.mu.Unlock()
	node, err := v.Stat("f")
	require.NoError(t, err)
	assert.True(t, node == Node(file), "a second file for one name")
	assert.True(t, node.ModTime().Equal(t1), node.ModTime())
	require.NoError(t, h.Close())
}

type listDuringSetModTime struct {
	fs.Object
	merge func()
}

func (o *listDuringSetModTime) SetModTime(ctx context.Context, modTime time.Time) error {
	err := o.Object.SetModTime(ctx, modTime)
	o.merge()
	return err
}
