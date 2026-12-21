package vfs

import (
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/stretchr/testify/require"
)

// Renaming a pending file onto an existing file replaces exactly the version
// the rename found there: the create carries that version as its baseline.
func TestB3RenamePendingOverExistingDestination(t *testing.T) {
	const payload = "pending bytes replacing b"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	seed := fixture.seedFile("folder-1", "b.txt", "existing version bytes")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, "folder/a.txt", payload)
	require.NoError(t, v.Rename("folder/a.txt", "folder/b.txt"))
	forceWriteback(t, v, "folder/b.txt")
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0 || v.cache.HeldItem("folder/b.txt") != ""
	}, 10*time.Second, 5*time.Millisecond)
	require.Empty(t, v.cache.HeldItem("folder/b.txt"))

	upload := fixture.uploadIDForParent(t, "folder-1")
	fixture.mu.Lock()
	got := fixture.uploads[upload]
	require.Equal(t, "b.txt", got.name)
	require.Equal(t, seed, got.expected, "the create must replace the version found at the rename")
	require.Equal(t, payload, string(got.content))
	require.Empty(t, fixture.refusals)
	fixture.mu.Unlock()
}

// A failed destination capture rolls the rename back completely: the pending
// file stays at its old name, dirty, runnable and with its old journal.
func TestB3RenamePendingCaptureFailureRollsBack(t *testing.T) {
	const payload = "pending bytes that stay at a"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, "folder/a.txt", payload)
	fixture.mu.Lock()
	fixture.failLists = true
	fixture.mu.Unlock()
	require.Error(t, v.Rename("folder/a.txt", "folder/b.txt"))
	fixture.mu.Lock()
	fixture.failLists = false
	fixture.mu.Unlock()

	require.NotNil(t, v.cache.DirtyItem("folder/a.txt"))
	require.Nil(t, v.cache.DirtyItem("folder/b.txt"))
	require.Empty(t, v.cache.HeldItem("folder/a.txt"))
	_, err := v.Stat("folder/b.txt")
	require.Error(t, err)
	require.Equal(t, payload, string(b3OpenBytes(t, v, "folder/a.txt")))
	creates, parts, completes, _, _ := fixture.counts()
	require.Zero(t, creates+parts+completes)

	// The old journal still pins a.txt, so write-back completes there.
	forceWriteback(t, v, "folder/a.txt")
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0 || v.cache.HeldItem("folder/a.txt") != ""
	}, 10*time.Second, 5*time.Millisecond)
	require.Empty(t, v.cache.HeldItem("folder/a.txt"))
	upload := fixture.uploadIDForParent(t, "folder-1")
	fixture.mu.Lock()
	require.Equal(t, "a.txt", fixture.uploads[upload].name)
	require.Equal(t, payload, string(fixture.uploads[upload].content))
	fixture.mu.Unlock()
}

// A file whose write-back already reached the server keeps today's rename
// behaviour: the attempt is cancelled and the renamed generation is held.
func TestB3RenameAfterAttemptStillHeld(t *testing.T) {
	const payload = "attempted bytes"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	fixture.failComplete = true
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, "folder/a.txt", payload)
	forceWriteback(t, v, "folder/a.txt")
	require.Eventually(t, func() bool {
		creates, _, completes, _, _ := fixture.counts()
		return creates == 1 && completes > 0
	}, 10*time.Second, 5*time.Millisecond)
	b3WaitAttempt(t, m, fixture.uploadID(t))

	require.NoError(t, v.Rename("folder/a.txt", "folder/b.txt"))
	forceWriteback(t, v, "folder/b.txt")
	require.Eventually(t, func() bool { return v.cache.HeldItem("folder/b.txt") != "" }, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, payload, string(b3OpenBytes(t, v, "folder/b.txt")))
	creates, _, _, _, _ := fixture.counts()
	require.Equal(t, 1, creates)
}

// b3BumpVersion publishes another writer's version of id.
func b3BumpVersion(fixture *b3ReconcileFixture, id string) {
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	entry := fixture.entries[id]
	entry.Generation++
	entry.Hash = &api.FileHash{Algorithm: "blake3", Value: strings.Repeat("ab", 32)}
}

// After a rename onto an existing file, another writer's newer version of the
// destination is refused, never overwritten.
func TestB3RenamePendingDestinationChangedAfterRename(t *testing.T) {
	const payload = "pending bytes for the old b"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	seed := fixture.seedFile("folder-1", "b.txt", "existing version bytes")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, "folder/a.txt", payload)
	require.NoError(t, v.Rename("folder/a.txt", "folder/b.txt"))
	b3BumpVersion(fixture, seed)
	forceWriteback(t, v, "folder/b.txt")
	require.Eventually(t, func() bool { return v.cache.HeldItem("folder/b.txt") != "" }, 10*time.Second, 5*time.Millisecond)
	creates, _, completes, _, _ := fixture.counts()
	require.Zero(t, creates+completes)
	fixture.mu.Lock()
	require.Contains(t, fixture.refusals, "upload_destination_changed")
	fixture.mu.Unlock()
	require.Equal(t, payload, string(b3OpenBytes(t, v, "folder/b.txt")))
}

// A directory rename never re-captures: a pending edit of an existing version
// whose file another writer changed meanwhile is held, not sent over it.
func TestB3DirRenameKeepsEditedVersionGuarded(t *testing.T) {
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	seed := fixture.seedFile("folder-1", "edited.txt", "original version bytes")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3EditInPlace(t, v, "folder/edited.txt", b3EditedBytes)
	b3BumpVersion(fixture, seed)
	require.NoError(t, v.Rename("folder", "moved"))
	forceWriteback(t, v, "moved/edited.txt")
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0 || v.cache.HeldItem("moved/edited.txt") != ""
	}, 10*time.Second, 5*time.Millisecond)
	creates, _, completes, _, _ := fixture.counts()
	require.Zero(t, creates+completes, "another writer's version must not be overwritten")
	require.NotEmpty(t, v.cache.HeldItem("moved/edited.txt"))
	require.Equal(t, b3EditedBytes, string(b3OpenBytes(t, v, "moved/edited.txt")))
}

// A directory rename moves a pending new file with its directory even when a
// capture would fail: the bytes are never left behind at the old path.
func TestB3DirRenameMovesPendingNewFile(t *testing.T) {
	const payload = "pending bytes moving with the directory"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, "folder/a.txt", payload)
	fixture.mu.Lock()
	fixture.failGets = 1000
	fixture.mu.Unlock()
	require.NoError(t, v.Rename("folder", "moved"))
	fixture.mu.Lock()
	fixture.failGets = 0
	fixture.mu.Unlock()

	require.True(t, v.cache.DirtyItem("folder/a.txt") == nil, "the pending file must move with its directory")
	require.NotNil(t, v.cache.DirtyItem("moved/a.txt"))
	require.Equal(t, payload, string(b3OpenBytes(t, v, "moved/a.txt")))
	creates, _, completes, _, _ := fixture.counts()
	require.Zero(t, creates+completes)
}
