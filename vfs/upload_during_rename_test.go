package vfs

import (
	"os"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// afterUploads makes every queued upload due and gives them half a second.
func afterUploads(v *VFS) {
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		queue := v.cache.Queue()["queue"].([]writeback.QueueInfo)
		if len(queue) == 0 {
			return
		}
		for _, queued := range queue {
			_ = v.cache.QueueSetExpiry(queued.ID, time.Now(), 0)
		}
	}
}

// slowRename renames the folder d to e and calls during when the files in d/s have
// their new names, but the folder is not in its place yet.
func slowRename(t *testing.T, v *VFS, during func()) {
	t.Helper()
	node, err := v.Stat("d/last")
	require.NoError(t, err)
	last := node.(*File) // those in the folder itself come after those in d/s
	last.mu.RLock()
	renamed := make(chan error, 1)
	go func() { renamed <- v.Rename("d", "e") }()
	require.Eventually(t, func() bool { return v.cache.DirtyItem("e/s/f") != nil }, 10*time.Second, time.Millisecond)
	during()
	last.mu.RUnlock()
	require.NoError(t, <-renamed)
}

func appendTo(t *testing.T, h Handle, text string) {
	t.Helper()
	_, err := h.Write([]byte(text))
	require.NoError(t, err)
	require.NoError(t, h.Close())
}

// changedBefore starts rclone again with the unsent file d/s/f, whose upload then
// has no file handle that knows of it.
func changedBefore(t *testing.T, isNew bool) *VFS {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "d/last", "last")
	putRemote(t, r, "d/s/other", "other")
	if !isNew {
		putRemote(t, r, "d/s/f", "old")
	}
	writeString(t, v, "d/s/f", "changed")
	return restartVFS(t, v)
}

func checkAppended(t *testing.T, v *VFS, name string) {
	t.Helper()
	got, err := v.ReadFile(name)
	require.NoError(t, err)
	assert.Equal(t, "changed+", string(got))
	uploadNow(t, v)
	view, remote := everyFile(t, v)
	assert.Equal(t, "changed+", view[name])
	assert.Equal(t, "changed+", remote[name])
}

// An upload that ends while the folder of the file gets its new name is known
// afterwards, also to a program which opened the file before.
func TestUploadEndsDuringDirRename(t *testing.T) {
	for _, isNew := range []bool{false, true} {
		for _, opened := range []string{"after", "after a listing", "before", "meanwhile"} {
			t.Run(map[bool]string{false: "changed", true: "new"}[isNew]+" opened "+opened, func(t *testing.T) {
				v := changedBefore(t, isNew)
				h, err := v.OpenFile("d/s/f", os.O_WRONLY|os.O_APPEND, 0)
				require.NoError(t, err)
				f := h.Node().(*File)
				node, err := v.Stat("d/s")
				require.NoError(t, err)
				folder := node.(*Dir)
				done := make(chan struct{})
				slowRename(t, v, func() {
					if opened == "after a listing" { // which has the version before the upload
						_, err := folder.ReadDirAll()
						require.NoError(t, err)
					}
					if opened == "meanwhile" { // it has looked for the object already
						f.muRW.Lock()
						go func() {
							defer close(done)
							appendTo(t, h, "+")
						}()
						time.Sleep(50 * time.Millisecond)
					}
					afterUploads(v)
				})
				switch opened {
				case "after", "after a listing":
					require.NoError(t, h.Close())
					h, err = v.OpenFile("e/s/f", os.O_WRONLY|os.O_APPEND, 0)
					require.NoError(t, err)
					appendTo(t, h, "+")
				case "before":
					appendTo(t, h, "+")
				case "meanwhile":
					afterUploads(v)
					f.muRW.Unlock()
					<-done
				}
				checkAppended(t, v, "e/s/f")
			})
		}
	}
}

// Without a rename a file can be opened just when its upload ends too, and that
// is known also if the directory tree does not have the file any more.
func TestUploadEndsDuringOpen(t *testing.T) {
	for _, flags := range []int{0, os.O_CREATE} {
		v := changedBefore(t, true)
		v.cache.SetUploaded(func(string, fs.Object) {})
		h, err := v.OpenFile("d/s/f", os.O_WRONLY|os.O_APPEND|flags, 0)
		require.NoError(t, err)
		f := h.Node().(*File)
		f.muRW.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			appendTo(t, h, "+")
		}()
		time.Sleep(50 * time.Millisecond) // it has looked for the object already
		afterUploads(v)
		require.Nil(t, v.cache.DirtyItem("d/s/f"))
		f.muRW.Unlock()
		<-done
		checkAppended(t, v, "d/s/f")
	}
}

// Else the open would create it again, which empties it.
func TestUploadEndsBeforeCreate(t *testing.T) {
	v := changedBefore(t, true)
	node, err := v.Stat("d/s/f")
	require.NoError(t, err)
	v.cache.SetUploaded(func(string, fs.Object) {})
	uploadNow(t, v)
	require.Nil(t, node.(*File).getObject())
	item, exists, err := node.(*File).handleItem(os.O_CREATE)
	require.NoError(t, err)
	assert.True(t, exists)
	v.cache.ReleaseHandle(item)
}

// The directory tree can have dropped a file that a program still has open.
func TestUploadEndsAfterForget(t *testing.T) {
	v := changedBefore(t, false)
	h, err := v.OpenFile("d/s/f", os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	node, err := v.Stat("d/s")
	require.NoError(t, err)
	require.False(t, node.(*Dir).ForgetAll())
	uploadNow(t, v)
	appendTo(t, h, "+")
	checkAppended(t, v, "d/s/f")
}
