package vfs

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A guarded file still waiting out --vfs-write-back when the process stops has
// no attempt yet. A restart must keep it dirty and runnable, not held.
func TestB3DirtyRestartBeforeAttempt(t *testing.T) {
	t.Skip("known defect (guarded_upload=true): a restart holds every never-attempted pending file as \"local guarded bytes are not proven\"")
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

	v = m.restart(t)
	t.Cleanup(v.Shutdown)
	require.NotNil(t, v.cache.DirtyItem(name))
	require.Empty(t, v.cache.HeldItem(name), "a never-attempted generation must not be held")
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0
	}, 10*time.Second, 5*time.Millisecond)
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
