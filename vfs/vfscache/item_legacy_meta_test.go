package vfscache

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type admissionAwareFs struct{ fs.Fs }

func (admissionAwareFs) CheckUploadAdmission(context.Context, fs.Object, string) (bool, error) {
	return false, nil
}

// Dirty metadata written by v1.76.1 (no upload generation) must still be
// uploaded and listed after an upgrade when guarded upload is off, also by an
// admission-aware backend.
func TestItemReloadLegacyDirtyMetadata(t *testing.T) {
	r, _ := newItemTestCache(t)
	opt := vfscommon.Opt
	opt.CachePollInterval = 0
	opt.WriteBack = 0
	opt.HandleCaching = 0
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c, err := New(ctx, admissionAwareFs{r.Fremote}, &opt, addVirtual)
	require.NoError(t, err)
	t.Cleanup(func() {
		cancel()
		c.WaitGuardedReconcile()
		require.NoError(t, c.CleanUp())
	})

	writeLegacyDirty(t, c.root, c.metaRoot, "legacy", "legacy dirty")

	avInfos.reset()
	item, _ := c._get("legacy")
	require.NoError(t, item.reload(context.Background()))
	assert.False(t, item.IsDirty())
	checkObject(t, r, "legacy", "legacy dirty")
	assert.Equal(t, []avInfo{{Remote: "legacy", Size: 12, IsDir: false}}, avInfos.get())
}

// writeLegacyDirty writes a dirty cache entry in the v1.76.1 metadata format.
func writeLegacyDirty(t *testing.T, root, metaRoot, name, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(root, 0o700))
	require.NoError(t, os.MkdirAll(metaRoot, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(content), 0o600))
	now := time.Now().UTC().Format(time.RFC3339Nano)
	size := strconv.Itoa(len(content))
	meta := `{"ModTime":"` + now + `","ATime":"` + now + `","Size":` + size + `,"Rs":[{"Pos":0,"Size":` + size + `}],"Fingerprint":"","Dirty":true}`
	require.NoError(t, os.WriteFile(filepath.Join(metaRoot, name), []byte(meta), 0o600))
}

// With guarded upload on, the same legacy metadata has no guarded journal and
// stays held: nothing is sent and the bytes are kept.
func TestItemReloadLegacyDirtyMetadataGuardedFailsClosed(t *testing.T) {
	fixture := new(b3GuardFixture)
	endpoint := b3GuardServer(t, fixture)
	root := t.TempDir()
	writeLegacyDirty(t, filepath.Join(root, "vfs", "b3-guard"), filepath.Join(root, "vfsMeta", "b3-guard"), "legacy.txt", "legacy dirty")

	_, c := b3GuardCache(t, root, endpoint)
	item, found := c.get("legacy.txt")
	require.True(t, found)
	require.NotEmpty(t, item.HeldReason())
	require.True(t, item.IsDirty())
	require.Empty(t, c.writeback.Queue())
	got, err := os.ReadFile(c.toOSPath("legacy.txt"))
	require.NoError(t, err)
	require.Equal(t, "legacy dirty", string(got))
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	require.Zero(t, fixture.creates+fixture.parts+fixture.completes+fixture.legacy)
}
