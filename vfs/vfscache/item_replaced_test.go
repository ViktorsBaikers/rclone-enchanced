package vfscache

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// version is one version of a file on the remote, full of one letter.
type version struct {
	fs.Object
	letter  byte
	modTime time.Time
	gone    atomic.Bool // replaced
	hang    atomic.Bool // reads wait until they are cancelled
	opens   atomic.Int32
}

func newVersion(c *Cache, letter byte, size int) *version {
	o := mockobject.New("film").WithContent(bytes.Repeat([]byte{letter}, size), mockobject.SeekModeNone)
	o.SetFs(c.fremote)
	return &version{Object: o, letter: letter, modTime: time.Unix(int64(letter), 0)}
}

func (v *version) ModTime(context.Context) time.Time { return v.modTime }

// ID says that an older version is not looked up by its name.
func (v *version) ID() string { return string(v.letter) }

func (v *version) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	v.opens.Add(1)
	if v.gone.Load() {
		return nil, fs.ErrorObjectNotFound
	}
	in, err := v.Object.Open(ctx, options...)
	if v.hang.Load() {
		return io.NopCloser(hanging{ctx}), nil
	}
	return in, err
}

type hanging struct{ ctx context.Context }

func (h hanging) Read([]byte) (int, error) {
	<-h.ctx.Done()
	time.Sleep(200 * time.Millisecond) // the time another open has
	return 0, h.ctx.Err()
}

// openVersion does what a file handle does at its first use.
func openVersion(t *testing.T, c *Cache, item *Item, v *version) *Item {
	t.Helper()
	item, err := c.OpenHandle(item, func() fs.Object { return v })
	require.NoError(t, err)
	return item
}

func readLetters(t *testing.T, item *Item, size int) string {
	t.Helper()
	buf := make([]byte, size)
	n, err := item.ReadAt(buf, 0)
	require.NoError(t, err)
	letters := ""
	for _, b := range buf[:n] {
		if !strings.Contains(letters, string(b)) {
			letters += string(b)
		}
	}
	return letters
}

func closeHandle(t *testing.T, c *Cache, item *Item) {
	t.Helper()
	require.NoError(t, item.Close(nil))
	c.ReleaseHandle(item)
}

// A film is replaced on the remote and opened again while the first write of a
// program syncs the data. The change has nowhere to go, so the program is told.
func TestReplacedDuringFirstWrite(t *testing.T) {
	for _, op := range []string{"write", "truncate"} {
		t.Run(op, func(t *testing.T) {
			_, c := newItemTestCacheHandleCaching(t, time.Minute)
			older, newer := newVersion(c, 'a', 1<<20), newVersion(c, 'b', 1<<20)
			writer := openVersion(t, c, c.HandleItem("film", 1, false), older)
			assert.Equal(t, "a", readLetters(t, writer, 4096))
			pending, reader := c.HandleItem("film", 1, false), (*Item)(nil)
			previous := fsync
			defer func() { fsync = previous }()
			fsync = func(f *os.File) error {
				if reader == nil {
					reader = pending // for the syncs of this open
					reader = openVersion(t, c, pending, newer)
				}
				return previous(f)
			}
			var err error
			if op == "write" {
				_, err = writer.WriteAt([]byte("mine"), 0)
			} else {
				err = writer.Truncate(10)
			}
			require.NotNil(t, reader, "the first change syncs the data")
			assert.ErrorIs(t, err, errStale)
			_, err = writer.WriteAt([]byte("mine"), 0)
			assert.ErrorIs(t, err, errStale, "the next one")
			assert.Equal(t, "a", readLetters(t, writer, 4096))
			assert.Equal(t, "b", readLetters(t, reader, 4096))
			closeHandle(t, c, writer)
			closeHandle(t, c, reader)
			assert.False(t, c.Item("film").IsDirty())
		})
	}
}

// Two handles have looked at the item, which nobody has open, and then open it
// with different versions of the file. Each reads its own one, and a change of
// the older one is not lost without a word.
func TestOpenTwoVersionsAtOnce(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	writer, reader := c.HandleItem("film", 1, false), c.HandleItem("film", 1, false)
	writer = openVersion(t, c, writer, older)
	assert.Equal(t, "a", readLetters(t, writer, 4096))
	if err := reader.openUnlessUploaded(newer, 0); err != nil { // OpenHandle was this far
		require.ErrorIs(t, err, errUploaded)
		reader = openVersion(t, c, reader, newer)
	}
	assert.Equal(t, "b", readLetters(t, reader, size))
	assert.Equal(t, "a", readLetters(t, writer, size))
	_, err := writer.WriteAt([]byte("mine"), 0)
	assert.ErrorIs(t, err, errStale)
	closeHandle(t, c, writer)
	closeHandle(t, c, reader)
}

// The downloaders of the version before are closed at the next open, which takes
// time if the source hangs. Another handle can open the file meanwhile.
func TestOpenWhileOldDownloadersClose(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	older.hang.Store(true)
	item := c.HandleItem("film", 1, false)
	require.NoError(t, item.Open(older))
	go func() { _, _ = item.ReadAt(make([]byte, 10), 0) }()
	require.Eventually(t, func() bool { return older.opens.Load() > 0 }, 10*time.Second, time.Millisecond)
	closeHandle(t, c, item) // in its grace period now

	first, second := c.HandleItem("film", 1, false), c.HandleItem("film", 1, false)
	opened := make(chan *Item)
	go func() { opened <- openVersion(t, c, first, newer) }()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.opens == 1 && item.fd == nil
	}, 10*time.Second, time.Millisecond)
	second = openVersion(t, c, second, newer)
	assert.Equal(t, "b", readLetters(t, second, size))
	first = <-opened
	assert.Equal(t, "b", readLetters(t, first, size))
	closeHandle(t, c, first)
	closeHandle(t, c, second)
}

// The file is removed and written anew while an open waits for the downloaders of
// the version before. That open has no part in the new file.
func TestRemovedWhileOldDownloadersClose(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	older.hang.Store(true)
	item := c.HandleItem("film", 1, false)
	require.NoError(t, item.Open(older))
	go func() { _, _ = item.ReadAt(make([]byte, 10), 0) }()
	require.Eventually(t, func() bool { return older.opens.Load() > 0 }, 10*time.Second, time.Millisecond)
	closeHandle(t, c, item)

	first := c.HandleItem("film", 1, false)
	opened := make(chan *Item)
	go func() { opened <- openVersion(t, c, first, newer) }()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.opens == 1 && item.fd == nil
	}, 10*time.Second, time.Millisecond)
	c.Remove("film")
	writer := c.HandleItem("film", 2, true)
	require.NoError(t, writer.Open(nil))
	mine := bytes.Repeat([]byte("m"), size)
	_, err := writer.WriteAt(mine, 0)
	require.NoError(t, err)

	first = <-opened
	assert.Equal(t, "b", readLetters(t, first, size))
	assert.Equal(t, "m", readLetters(t, writer, size))
	data, err := os.ReadFile(c.toOSPath("film"))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(mine, data), "the file in the cache")
	closeHandle(t, c, first)
	closeHandle(t, c, writer)
}

// A file that takes the name leaves the item to the handles of the one before.
// A change through those is not lost without a word.
func TestNameTakenFromCleanWriter(t *testing.T) {
	for _, how := range []string{"created", "replaced"} {
		t.Run(how, func(t *testing.T) {
			_, c := newItemTestCacheHandleCaching(t, time.Minute)
			writer := openVersion(t, c, c.HandleItem("film", 1, false), newVersion(c, 'a', 1<<20))
			assert.Equal(t, "a", readLetters(t, writer, 4096))
			if how == "replaced" {
				c.Leave("film")
			}
			other := c.HandleItem("film", 2, how == "created")
			require.NotSame(t, writer, other)
			_, err := writer.WriteAt([]byte("mine"), 0)
			assert.ErrorIs(t, err, errStale)
			closeHandle(t, c, writer)
			c.ReleaseHandle(other)
		})
	}
}
