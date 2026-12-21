package vfs

import (
	"net/http"
	"testing"
	"time"

	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/stretchr/testify/require"
)

const (
	b3GuardFolder   = "a1a1a1a1-a1a1-4a1a-8a1a-a1a1a1a1a1a1"
	b3GuardOther    = "b2b2b2b2-b2b2-4b2b-8b2b-b2b2b2b2b2b2"
	b3GuardResource = "c3c3c3c3-c3c3-4c3c-8c3c-c3c3c3c3c3c3"
	b3GuardNew      = "d4d4d4d4-d4d4-4d4d-8d4d-d4d4d4d4d4d4"
)

// b3GuardedEventUpload writes name through an events-on mount and runs events
// on the test goroutine while the server holds the committed completion.
func b3GuardedEventUpload(t *testing.T, fixture *b3ReconcileFixture, name, payload string, events func(s b3VFSStream, streams <-chan b3VFSStream, upload *b3Upload)) *VFS {
	t.Helper()
	m := b3NewRestartMount(t)
	v, streams := m.startEvents(t, fixture)
	t.Cleanup(v.Shutdown)
	s := b3VFSStart(t, streams)
	completing, released := make(chan *b3Upload, 1), make(chan struct{})
	fixture.completeHook = func(upload *b3Upload) {
		completing <- upload
		<-released
	}
	b3WritePending(t, v, name, payload)
	forceWriteback(t, v, name)
	events(s, streams, b3VFSReceive(t, completing))
	close(released)
	require.Eventually(t, func() bool {
		// A transient failure goes back on the queue; run it again now.
		for _, info := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
			if info.Name == name && !info.Uploading {
				_ = v.cache.QueueSetExpiry(info.ID, time.Now(), 0)
			}
		}
		return v.cache.DirtyItem(name) == nil || v.cache.HeldItem(name) != ""
	}, 10*time.Second, 10*time.Millisecond)
	return v
}

// The upload's own file.created and an unrelated folder.created move the fence
// between the committed completion and installation; neither holds it.
func TestB3GuardedUploadSurvivesOwnAndUnrelatedEvents(t *testing.T) {
	fixture := newB3ReconcileFixture()
	fixture.addFolder(b3GuardFolder, "folder", "")
	fixture.addFolder(b3GuardOther, "other", "")
	const name, payload = "folder/pending.txt", "guarded bytes across namespace events"
	v := b3GuardedEventUpload(t, fixture, name, payload, func(s b3VFSStream, streams <-chan b3VFSStream, upload *b3Upload) {
		fixture.reveal()
		s = b3VFSApply(t, s, streams, 11, b3VFSChange(11, "file.created", b3GuardResource, "file", "", b3VFSLocation(b3GuardFolder, "pending.txt")))
		b3VFSApply(t, s, streams, 12, b3VFSChange(12, "file.created", b3GuardNew, "folder", "", b3VFSLocation(b3GuardOther, "new")))
	})
	require.Empty(t, v.cache.HeldItem(name))
	require.Nil(t, v.cache.DirtyItem(name))
	_, _, completes, _, _ := fixture.counts()
	require.Equal(t, 1, completes)
	require.Equal(t, payload, string(fixture.uploadContent(fixture.uploadID(t))))
}

// A parent moved while the upload completes is a real mismatch: it holds, and
// the reason names the parent.
func TestB3GuardedUploadHeldWhenParentMoved(t *testing.T) {
	fixture := newB3ReconcileFixture()
	fixture.addFolder(b3GuardFolder, "folder", "")
	const name, payload = "folder/pending.txt", "guarded bytes whose parent moved"
	v := b3GuardedEventUpload(t, fixture, name, payload, func(s b3VFSStream, streams <-chan b3VFSStream, upload *b3Upload) {
		fixture.setEntry(b3GuardFolder, "moved", "folder", "")
		fixture.mu.Lock()
		upload.segments = []string{"moved"}
		fixture.mu.Unlock()
		fixture.reveal()
		b3VFSApply(t, s, streams, 11, b3VFSChange(11, "file.updated", b3GuardFolder, "folder",
			b3VFSLocation("", "folder"), b3VFSLocation("", "moved")))
	})
	require.Contains(t, v.cache.HeldItem(name), "parent")
	require.NotNil(t, v.cache.DirtyItem(name))
	_, _, completes, _, _ := fixture.counts()
	require.Equal(t, 1, completes)
	require.Equal(t, payload, string(fixture.uploadContent(fixture.uploadID(t))))
}

// A transient failure of the fence's parent read is retried, not held, and the
// retry installs the result clean.
func TestB3GuardedUploadRetriesTransientFence(t *testing.T) {
	fixture := newB3ReconcileFixture()
	fixture.addFolder(b3GuardFolder, "folder", "")
	const name, payload = "folder/pending.txt", "guarded bytes across a transient fence read"
	v := b3GuardedEventUpload(t, fixture, name, payload, func(s b3VFSStream, streams <-chan b3VFSStream, upload *b3Upload) {
		fixture.reveal()
		b3VFSApply(t, s, streams, 11, b3VFSChange(11, "file.created", b3GuardResource, "file", "", b3VFSLocation(b3GuardFolder, "pending.txt")))
		fixture.mu.Lock()
		fixture.failGets = 2
		fixture.mu.Unlock()
	})
	require.Empty(t, v.cache.HeldItem(name))
	require.Nil(t, v.cache.DirtyItem(name))
	fixture.mu.Lock()
	require.Zero(t, fixture.failGets, "the fence read failed before the retry")
	fixture.mu.Unlock()
	require.Equal(t, payload, string(fixture.uploadContent(fixture.uploadID(t))))
}

// Another file id at the name when the upload installs is the concurrent change
// the fence used to catch: it holds and names the name.
func TestB3GuardedUploadHeldWhenNameReplaced(t *testing.T) {
	fixture := newB3ReconcileFixture()
	fixture.addFolder(b3GuardFolder, "folder", "")
	const name, payload = "folder/pending.txt", "guarded bytes whose name was taken"
	v := b3GuardedEventUpload(t, fixture, name, payload, func(s b3VFSStream, streams <-chan b3VFSStream, upload *b3Upload) {
		fixture.reveal()
		fixture.setEntry("file-"+upload.id, "pending.txt", "file", "elsewhere-1")
		fixture.setEntry("intruder", "pending.txt", "file", b3GuardFolder)
		b3VFSApply(t, s, streams, 11, b3VFSChange(11, "file.created", b3GuardResource, "file", "", b3VFSLocation(b3GuardFolder, "pending.txt")))
	})
	require.Contains(t, v.cache.HeldItem(name), "name no longer holds the result")
	require.NotNil(t, v.cache.DirtyItem(name))
	_, _, completes, _, _ := fixture.counts()
	require.Equal(t, 1, completes)
}

// An expired credential while the fence re-reads the parent is transient: the
// upload is retried and installed, never held as a moved parent.
func TestB3GuardedUploadRetriesUnauthorizedParentCheck(t *testing.T) {
	fixture := newB3ReconcileFixture()
	fixture.addFolder(b3GuardFolder, "folder", "")
	const name, payload = "folder/pending.txt", "guarded bytes across an expired credential"
	v := b3GuardedEventUpload(t, fixture, name, payload, func(s b3VFSStream, streams <-chan b3VFSStream, upload *b3Upload) {
		fixture.reveal()
		b3VFSApply(t, s, streams, 11, b3VFSChange(11, "file.created", b3GuardResource, "file", "", b3VFSLocation(b3GuardFolder, "pending.txt")))
		fixture.mu.Lock()
		fixture.failGets, fixture.failCode = 1, http.StatusUnauthorized
		fixture.mu.Unlock()
	})
	require.Empty(t, v.cache.HeldItem(name))
	require.Nil(t, v.cache.DirtyItem(name))
	fixture.mu.Lock()
	require.Zero(t, fixture.failGets, "the parent check saw the 401")
	fixture.mu.Unlock()
}
