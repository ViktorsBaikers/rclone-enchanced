package vfscache

import (
	"bufio"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureDebug collects every log line at DEBUG and above.
func captureDebug(t *testing.T) *lockedLog {
	l := new(lockedLog)
	ci := fs.GetConfig(context.Background())
	old := ci.LogLevel
	ci.LogLevel = fs.LogLevelDebug
	fs.SetLogger(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
	t.Cleanup(func() {
		ci.LogLevel = old
		fs.SetLogger(slog.Default().Handler())
	})
	return l
}

func (l *lockedLog) lines(level, msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for s := bufio.NewScanner(strings.NewReader(l.buf.String())); s.Scan(); {
		if strings.Contains(s.Text(), "level="+level) && strings.Contains(s.Text(), msg) {
			n++
		}
	}
	return n
}

// A partial item without a remote source reports the cause once at ERROR;
// its retries log at DEBUG.
func TestIncompleteItemLogsErrorOnce(t *testing.T) {
	logs := captureDebug(t)
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
	writeDirtyEntry(t, c, "gone.txt", "ABCDE", 10, 5, "gone-fingerprint")
	item, _ := c.get("gone.txt")
	for range 5 {
		require.ErrorIs(t, item.store(context.Background(), nil), ErrIncompleteSource)
	}
	assert.Equal(t, 1, logs.lines("ERROR", incompleteMsg))
	assert.Equal(t, 4, logs.lines("DEBUG", "partially cached file still has no remote source"))
	assert.True(t, item.IsDirty())
}

// Completing the item clears the logged state, so a later failure is
// reported at ERROR again.
func TestIncompleteLoggedResetsAfterSuccess(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, time.Hour)
	ctx := context.Background()
	modTime := time.Now()
	r.WriteObject(ctx, "part.txt", "0123456789", modTime)
	obj, err := r.Fremote.NewObject(ctx, "part.txt")
	require.NoError(t, err)
	writeDirtyEntry(t, c, "part.txt", "ABCDE", 10, 5, fs.Fingerprint(ctx, obj, vfscommon.Opt.FastFingerprint))
	require.NoError(t, obj.Remove(ctx))
	item, _ := c.get("part.txt")

	require.ErrorIs(t, item.store(ctx, nil), ErrIncompleteSource)
	item.mu.Lock()
	assert.True(t, item.incompleteLogged)
	item.mu.Unlock()

	r.WriteObject(ctx, "part.txt", "0123456789", modTime)
	require.NoError(t, item.store(ctx, nil))
	item.mu.Lock()
	assert.False(t, item.incompleteLogged)
	item.mu.Unlock()
	checkObject(t, r, "part.txt", "ABCDE56789")
}

// With --vfs-write-back 0 a partial item completed from its remote object is
// uploaded by the nested close; the outer store still reports the new object
// to the VFS layer exactly once.
func TestSyncStoreCompletesAndReportsObject(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 0)
	ctx := context.Background()
	r.WriteObject(ctx, "part.txt", "0123456789", time.Now())
	obj, err := r.Fremote.NewObject(ctx, "part.txt")
	require.NoError(t, err)
	writeDirtyEntry(t, c, "part.txt", "ABCDE", 10, 5, fs.Fingerprint(ctx, obj, vfscommon.Opt.FastFingerprint))
	item, _ := c.get("part.txt")

	var stored []fs.Object
	require.NoError(t, item.Open(nil))
	require.NoError(t, item.Close(func(o fs.Object) { stored = append(stored, o) }))
	require.Len(t, stored, 1)
	assert.Equal(t, "part.txt", stored[0].Remote())
	assert.False(t, item.IsDirty())
	checkObject(t, r, "part.txt", "ABCDE56789")
}
