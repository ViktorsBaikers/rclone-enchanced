package vfs

import (
	"testing"
	"time"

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
		return v.cache.DirtyItem(name) == nil || v.cache.HeldItem(name) != ""
	}, 10*time.Second, time.Millisecond)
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
