package vfscache

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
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
	return captureLog(t, slog.LevelDebug)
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

// It is reported at each start, not only at the upload.
func TestIncompleteItemLoggedAtStart(t *testing.T) {
	logs := captureErrors(t)
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	writeDirtyEntry(t, c, "gone.txt", "ABCDE", 10, 5, "gone-fingerprint")
	require.NoError(t, c.reload(context.Background()))
	assert.Equal(t, 1, logs.count(incompleteMsg))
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

type committedConflict struct{}

func (committedConflict) Error() string        { return "committed conflict" }
func (committedConflict) UploadConflict() bool { return true }

// conflictPutFs rejects every upload with a committed-result conflict.
type conflictPutFs struct{ fs.Fs }

func (f *conflictPutFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return nil, fmt.Errorf("upload: %w", committedConflict{})
}

// A conflict-held item renamed away keeps its hold under the new name, and a
// later rename onto its old name does not drop it from the queue.
func TestConflictHoldSurvivesRenames(t *testing.T) {
	logs := captureErrors(t)
	_, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { return &conflictPutFs{Fs: inner} }, 10*time.Millisecond)
	write := func(name, data string) {
		item, _ := c.get(name)
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte(data), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	const reason = "upload conflicts with a committed result"
	write("a.txt", "held bytes")
	require.Eventually(t, func() bool {
		return strings.Contains(c.HeldItem("a.txt"), reason)
	}, 15*time.Second, 5*time.Millisecond)
	assert.True(t, c.HeldInTree("a.txt"))
	assert.Equal(t, 1, logs.lines("ERROR", reason+"; the remote has another file with this name; this one is not sent before you rename it or delete the other one on the remote"))

	require.NoError(t, c.Rename("a.txt", "b.txt", nil))
	write("c.txt", "other")
	require.NoError(t, c.Rename("c.txt", "a.txt", nil))

	assert.Contains(t, c.HeldItem("b.txt"), reason)
	held := 0
	for _, q := range c.writeback.Queue() {
		if q.Held != "" {
			held++
			assert.Equal(t, "b.txt", q.Name)
		}
	}
	assert.Equal(t, 1, held)
	got, err := os.ReadFile(c.toOSPath("b.txt"))
	require.NoError(t, err)
	assert.Equal(t, "held bytes", string(got))
}

// sanitizedConflictFs is a conflict remote that asks for sanitized
// write-back logs, as the teldrive backend does.
type sanitizedConflictFs struct{ conflictPutFs }

func (*sanitizedConflictFs) SanitizeWriteBackLogs() bool { return true }

// Write-back failure logs keep upstream's name and error text unless the
// remote asks for sanitized logs.
func TestWritebackLogsSanitizedOnlyOnRequest(t *testing.T) {
	for _, sanitized := range []bool{false, true} {
		t.Run(fmt.Sprint(sanitized), func(t *testing.T) {
			logs := captureErrors(t)
			_, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs {
				if sanitized {
					return &sanitizedConflictFs{conflictPutFs{Fs: inner}}
				}
				return &conflictPutFs{Fs: inner}
			}, 10*time.Millisecond)
			item, _ := c.get("secret-name.txt")
			require.NoError(t, item.Open(nil))
			_, err := item.WriteAt([]byte("bytes"), 0)
			require.NoError(t, err)
			require.NoError(t, item.Close(nil))
			require.Eventually(t, func() bool { return logs.count("failed to upload try #1") == 1 }, 10*time.Second, 5*time.Millisecond)
			line := func(s string) bool {
				return logs.lines("ERROR", "failed to upload try #1") == 1 && writebackLine(logs, s)
			}
			assert.Equal(t, !sanitized, line("secret-name.txt"))
			assert.Equal(t, !sanitized, line("committed conflict"))
			assert.Equal(t, sanitized, line("queue item"))
			assert.Equal(t, sanitized, line("upload conflicts with a committed result"))
		})
	}
}

// writebackLine reports whether the first write-back failure line contains s.
func writebackLine(l *lockedLog, s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.Contains(line, "failed to upload try #1") {
			return strings.Contains(line, s)
		}
	}
	return false
}
