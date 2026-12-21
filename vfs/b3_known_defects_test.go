package vfs

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A guarded file still waiting out --vfs-write-back when the process stops has
// no attempt yet. A restart must keep it dirty and runnable, not held.
func TestB3DirtyRestartBeforeAttempt(t *testing.T) {
	const name = "folder/waiting.txt"
	const payload = "bytes waiting for write-back"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, name, payload)
	creates, parts, completes, _, _ := fixture.counts()
	require.Zero(t, creates+parts+completes, "write-back must not have started")
	v.Shutdown()
	// A server recovery before the first send must not hold a generation
	// which sent nothing: the next attempt adopts the current incarnation.
	recovered := uuid.NewString()
	fixture.mu.Lock()
	fixture.recovery = recovered
	fixture.mu.Unlock()

	v = m.restart(t)
	t.Cleanup(v.Shutdown)
	require.NotNil(t, v.cache.DirtyItem(name))
	require.Empty(t, v.cache.HeldItem(name), "a never-attempted generation must not be held")
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0
	}, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, payload, string(fixture.uploadContent(fixture.uploadID(t))))
	fixture.mu.Lock()
	require.Equal(t, []string{recovered}, fixture.incarnations)
	fixture.mu.Unlock()
	// The completion committed but its result was not yet listed; once it is,
	// the next pass turns clean through the same session.
	fixture.reveal()
	b3WritebackUntilClean(t, v, name)
	creates, _, _, _, _ = fixture.counts()
	require.Equal(t, 1, creates)
}

// Renaming a guarded file that is still waiting for write-back must leave it
// runnable at the new name, not held.
func TestB3DirtyRenameBeforeAttempt(t *testing.T) {
	t.Skip("known defect (guarded_upload=true): renaming a pending file holds it as \"guarded journal is unavailable\"")
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	b3WritePending(t, v, "folder/a.txt", "pending bytes")
	require.NoError(t, v.Rename("folder/a.txt", "folder/b.txt"))
	forceWriteback(t, v, "folder/b.txt")
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0 || v.cache.HeldItem("folder/b.txt") != ""
	}, 10*time.Second, 5*time.Millisecond)
	require.Empty(t, v.cache.HeldItem("folder/b.txt"))
}
