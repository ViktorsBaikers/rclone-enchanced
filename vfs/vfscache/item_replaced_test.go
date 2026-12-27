package vfscache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	gone    atomic.Bool   // replaced
	hang    atomic.Bool   // reads wait until they are cancelled
	hold    chan struct{} // each open waits until this is closed, if it is set
	slow    chan struct{} // reads wait until this is closed, if it is set, whatever is cancelled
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
	if v.hold != nil {
		<-v.hold
	}
	if v.gone.Load() {
		return nil, fs.ErrorObjectNotFound
	}
	in, err := v.Object.Open(ctx, options...)
	if v.hang.Load() {
		return io.NopCloser(hanging{ctx}), nil
	}
	if v.slow != nil && err == nil {
		return slowReader{in, v.slow}, nil
	}
	return in, err
}

type slowReader struct {
	io.ReadCloser
	wait chan struct{}
}

func (r slowReader) Read(b []byte) (int, error) {
	<-r.wait
	return r.ReadCloser.Read(b)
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
	item, err := c.OpenHandle(item, func() (fs.Object, error) { return v, nil }, func() (*Item, error) { return c.HandleItem("film", 1, false), nil })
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

// Three handles have the item of a film that is replaced then. One has the old
// version open, and the next opens the new one. The last one gets that too.
func TestOpenLateAfterReplacement(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	first, second, last := c.HandleItem("film", 1, false), c.HandleItem("film", 1, false), c.HandleItem("film", 1, false)
	first = openVersion(t, c, first, older)
	second = openVersion(t, c, second, newer)
	old := last
	gone := errors.New("gone")
	_, err := c.OpenHandle(last, func() (fs.Object, error) { return newer, nil }, func() (*Item, error) { return nil, gone })
	require.ErrorIs(t, err, gone, "the file is not there any more")
	last = openVersion(t, c, last, newer)
	require.NotSame(t, old, last)
	require.Same(t, second, last)
	assert.Equal(t, "a", readLetters(t, first, size))
	assert.Equal(t, "b", readLetters(t, last, size))
	_, err = last.WriteAt([]byte("b"), 0)
	require.NoError(t, err)
	for _, item := range []*Item{first, second, last} {
		closeHandle(t, c, item)
	}
}

// The downloaders of the version before are closed at the next open, which takes
// time if the source hangs. Another handle can open the file meanwhile.
func TestOpenWhileOldDownloadersClose(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	newer := newVersion(c, 'b', size)
	_, opened := openWhileOldDownloadersClose(t, c, newer)
	second := openVersion(t, c, c.HandleItem("film", 1, false), newer)
	assert.Equal(t, "b", readLetters(t, second, size))
	first := <-opened
	assert.Equal(t, "b", readLetters(t, first, size))
	closeHandle(t, c, first)
	closeHandle(t, c, second)
}

// The file is removed and written anew while an open waits for the downloaders of
// the version before. That open has no part in the new file.
func TestRemovedWhileOldDownloadersClose(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	_, opened := openWhileOldDownloadersClose(t, c, newVersion(c, 'b', size))
	c.Remove("film")
	writer := c.HandleItem("film", 2, true)
	require.NoError(t, writer.Open(nil))
	mine := bytes.Repeat([]byte("m"), size)
	_, err := writer.WriteAt(mine, 0)
	require.NoError(t, err)

	first := <-opened
	assert.Equal(t, "b", readLetters(t, first, size))
	assert.Equal(t, "m", readLetters(t, writer, size))
	data, err := os.ReadFile(c.toOSPath("film"))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(mine, data), "the file in the cache")
	closeHandle(t, c, first)
	closeHandle(t, c, writer)
}

// A film of another size is opened and then taken from its name while the open
// waits for the downloaders of the version before. What these still write is not
// for the new version.
func TestRemovedWhileOldDownloadersWrite(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	first, opened := openWhileOldDownloadersClose(t, c, newVersion(c, 'b', size+4096))
	c.Remove("film")
	_, _, _ = first.WriteAtNoOverwrite(bytes.Repeat([]byte("a"), 4096), 8192) // an old downloader
	first = <-opened
	assert.Equal(t, "b", readLetters(t, first, size+4096))
	closeHandle(t, c, first)
}

// The film is renamed while an open waits for the downloaders of the version
// before. The data has to be in the file of the new name.
func TestRenamedWhileOldDownloadersClose(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	newer := newVersion(c, 'b', size)
	_, opened := openWhileOldDownloadersClose(t, c, newer)
	require.NoError(t, c.Rename("film", "dir/film2", newer))
	first := <-opened
	require.NotNil(t, first)
	assert.Equal(t, "b", readLetters(t, first, size))
	data, err := os.ReadFile(c.toOSPath("dir/film2"))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(bytes.Repeat([]byte("b"), size), data), "the file in the cache")
	assert.NoFileExists(t, c.toOSPath("film"))
	closeHandle(t, c, first)
}

// openWhileOldDownloadersClose opens newer while the downloaders of another
// version hang. It returns meanwhile, and opened gets the item at the end.
func openWhileOldDownloadersClose(t *testing.T, c *Cache, newer *version) (item *Item, opened chan *Item) {
	older := newVersion(c, 'a', 1<<20)
	older.hang.Store(true)
	item = c.HandleItem("film", 1, false)
	require.NoError(t, item.Open(older))
	go func() { _, _ = item.ReadAt(make([]byte, 10), 0) }()
	require.Eventually(t, func() bool { return older.opens.Load() > 0 }, 10*time.Second, time.Millisecond)
	closeHandle(t, c, item) // in its grace period now
	item, opened = c.HandleItem("film", 1, false), make(chan *Item)
	go func() {
		defer close(opened)
		opened <- openVersion(t, c, item, newer)
	}()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.opens == 1 && item.fd == nil
	}, 10*time.Second, time.Millisecond)
	return item, opened
}

// The close of a changed file fetches its missing parts first. Another handle can
// open the file and close it meanwhile, but it is closed only once.
func TestCloseChangedFileTwice(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	c.opt.WriteBack = fs.Duration(time.Hour)
	film := newVersion(c, 'a', size)
	film.hold = make(chan struct{})
	item := openVersion(t, c, c.HandleItem("film", 1, false), film)
	_, err := item.WriteAt([]byte("mine"), size)
	require.NoError(t, err)
	closed := make(chan error, 2)
	fetching := func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.opens == 0 && film.opens.Load() > 0
	}
	go func() { closed <- item.Close(nil) }()
	require.Eventually(t, fetching, 10*time.Second, time.Millisecond)
	require.Same(t, item, openVersion(t, c, c.HandleItem("film", 1, false), film))
	go func() { closed <- item.Close(nil) }()
	require.Eventually(t, fetching, 10*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // until the second one waits too
	close(film.hold)
	require.NoError(t, <-closed)
	require.NoError(t, <-closed)
	require.NoError(t, item.Open(film))
	assert.Equal(t, "am", readLetters(t, item, size+1))
	_, err = item.WriteAt([]byte("mine"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
}

// A player that needs parts of a replaced film which are not cached gets errors.
// The log says once why, and there is no request for each read.
func TestReadPartsOfReplacedVersion(t *testing.T) {
	const size = 8 << 20
	for _, streams := range []int{0, 4} {
		for _, reopened := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams=%d,reopened=%v", streams, reopened), func(t *testing.T) {
				_, c := newItemTestCacheHandleCaching(t, time.Minute)
				var ci *fs.ConfigInfo
				c.ctx, ci = fs.AddConfig(c.ctx)
				ci.BufferSize, c.opt.ChunkStreams, c.opt.ChunkSize = 64<<10, streams, 64<<10
				older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
				player := openVersion(t, c, c.HandleItem("film", 1, false), older)
				assert.Equal(t, "a", readLetters(t, player, 4096))
				time.Sleep(100 * time.Millisecond) // the read ahead
				older.gone.Store(true)
				older.opens.Store(0)
				log := captureLog(t, fs.SlogLevelNotice)
				read := func() {
					for range 20 {
						_, err := player.ReadAt(make([]byte, 4096), size-1<<20)
						assert.ErrorIs(t, err, fs.ErrorContentLost)
						assert.ErrorContains(t, err, "replaced")
					}
				}
				read()
				if reopened {
					reader := openVersion(t, c, c.HandleItem("film", 1, false), newer)
					assert.Equal(t, "b", readLetters(t, reader, size))
					read()
					closeHandle(t, c, reader)
				}
				assert.Equal(t, "a", readLetters(t, player, 4096), "what is cached")
				assert.LessOrEqual(t, older.opens.Load(), int32(max(1, streams)))
				assert.Equal(t, 1, log.count("\n"), "lines")
				assert.Equal(t, 1, log.count("replaced"))
				closeHandle(t, c, player)
			})
		}
	}
}

// A changed film is replaced on the remote by a shorter version before all of it
// is cached. What is missing can not be read, also not as zeros.
func TestReadChangedFileOfLongerVersion(t *testing.T) {
	const size = 8 << 20
	r, c := newItemTestCacheHandleCaching(t, time.Minute)
	c.opt.WriteBack = fs.Duration(time.Hour)
	var ci *fs.ConfigInfo
	c.ctx, ci = fs.AddConfig(c.ctx)
	ci.BufferSize, c.opt.ChunkSize = 64<<10, 64<<10
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size/4)
	item := openVersion(t, c, c.HandleItem("film", 1, false), older)
	_, err := item.WriteAt(bytes.Repeat([]byte("m"), size/2), 0)
	require.NoError(t, err)
	older.gone.Store(true)
	r.WriteObject(c.ctx, "film", strings.Repeat("b", size/4), newer.modTime)
	require.NoError(t, item.Close(nil))
	item = openVersion(t, c, item, newer)
	for _, off := range []int64{size/2 - 2048, size - 1<<20} {
		_, err = item.ReadAt(make([]byte, 4096), off)
		assert.ErrorContains(t, err, "no longer has the version", "at %d", off)
	}
	require.NoError(t, item.Close(nil))
}

// A film that was stored again without a change has another ID. Handles that have
// it open go on with that one.
func TestReadFileStoredAgain(t *testing.T) {
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	var ci *fs.ConfigInfo
	c.ctx, ci = fs.AddConfig(c.ctx)
	ci.BufferSize, c.opt.ChunkSize = 64<<10, 64<<10
	const size = 8 << 20
	before, after := newVersion(c, 'a', size), newVersion(c, 'a', size)
	player := openVersion(t, c, c.HandleItem("film", 1, false), before)
	assert.Equal(t, "a", readLetters(t, player, 4096))
	before.gone.Store(true)
	_, err := player.ReadAt(make([]byte, 4096), size/2)
	require.ErrorIs(t, err, fs.ErrorContentLost)
	require.NoError(t, player.Close(nil))
	require.NoError(t, player.Open(after)) // in the grace period
	assert.Equal(t, "a", readLetters(t, player, size))
	closeHandle(t, c, player)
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

// A film that was in the trash comes back, or the server did not find it once.
// It is read again soon, but a gone one is not asked for with each read.
func TestReadVersionThatComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 8 << 20
		_, c := newItemTestCacheHandleCaching(t, time.Minute)
		var ci *fs.ConfigInfo
		c.ctx, ci = fs.AddConfig(c.ctx)
		ci.BufferSize = 0 // the buffers are shared with the other tests
		film := newVersion(c, 'a', size)
		film.gone.Store(true)
		player := openVersion(t, c, c.HandleItem("film", 1, false), film)
		log := captureLog(t, fs.SlogLevelNotice)
		for range 60 {
			_, err := player.ReadAt(make([]byte, 4096), size/2)
			assert.ErrorIs(t, err, fs.ErrorContentLost)
			time.Sleep(time.Second)
		}
		assert.LessOrEqual(t, film.opens.Load(), int32(7), "requests in a minute")
		assert.Equal(t, 1, log.count("\n"), "lines")
		film.gone.Store(false)
		time.Sleep(10 * time.Second)
		assert.Equal(t, "a", readLetters(t, player, size), "the same handle")
		closeHandle(t, c, player)
		player = openVersion(t, c, c.HandleItem("film", 1, false), film)
		assert.Equal(t, "a", readLetters(t, player, size))
		closeHandle(t, c, player)
	})
}

// A film was replaced on the remote and is opened while a rename closes the
// downloaders of the version before. What these still write is not for the new
// one.
func TestOpenDuringRename(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	item := graceWithSlowDownloader(t, c, older)
	pending := c.HandleItem("film", 1, false)
	renamed, opened := make(chan error), make(chan *Item)
	go func() { renamed <- c.Rename("film", "other", newer) }()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.downloaders == nil
	}, 10*time.Second, time.Millisecond)
	go func() {
		defer close(opened)
		opened <- openVersion(t, c, pending, newer)
	}()
	time.Sleep(100 * time.Millisecond) // the open waits or goes on
	close(older.slow)
	require.NoError(t, <-renamed)
	reader := <-opened
	require.NotNil(t, reader)
	assert.Equal(t, "b", readLetters(t, reader, size))
	closeHandle(t, c, reader)
}

// graceWithSlowDownloader returns an item in its grace period, whose downloader
// waits for data of film.
func graceWithSlowDownloader(t *testing.T, c *Cache, film *version) *Item {
	film.slow = make(chan struct{})
	item := openVersion(t, c, c.HandleItem("film", 1, false), film)
	go func() { _, _ = item.ReadAt(make([]byte, 10), 0) }()
	require.Eventually(t, func() bool { return film.opens.Load() > 0 }, 10*time.Second, time.Millisecond)
	closeHandle(t, c, item)
	return item
}

// A program reads a film that was replaced on the remote. The mount renames the
// file, which is the new version by then. The program does not get parts of it.
func TestRenameWhileReplacedVersionIsRead(t *testing.T) {
	const size = 8 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	var ci *fs.ConfigInfo
	c.ctx, ci = fs.AddConfig(c.ctx)
	ci.BufferSize, c.opt.ChunkSize = 64<<10, 64<<10
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size+1)
	player := openVersion(t, c, c.HandleItem("film", 1, false), older)
	assert.Equal(t, "a", readLetters(t, player, 4096))
	older.gone.Store(true)
	require.NoError(t, c.Rename("film", "other", newer))
	buf := make([]byte, 4096)
	_, err := player.ReadAt(buf, size/2)
	assert.ErrorIs(t, err, fs.ErrorContentLost)
	assert.NotContains(t, string(buf), "b")
	closeHandle(t, c, player)
	reader := c.HandleItem("other", 1, false)
	reader, err = c.OpenHandle(reader, func() (fs.Object, error) { return newer, nil }, func() (*Item, error) { return c.HandleItem("other", 1, false), nil })
	require.NoError(t, err)
	assert.Equal(t, "b", readLetters(t, reader, size+1))
	closeHandle(t, c, reader)
}

// A changed film is not cached whole when another one replaces it, which is then
// moved away. Its missing parts do not come from that one, though its ID finds it.
func TestReadChangedFileOfMovedVersion(t *testing.T) {
	const size = 8 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	c.opt.WriteBack = fs.Duration(time.Hour)
	var ci *fs.ConfigInfo
	c.ctx, ci = fs.AddConfig(c.ctx)
	ci.BufferSize, c.opt.ChunkSize = 64<<10, 64<<10
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	item := openVersion(t, c, c.HandleItem("film", 1, false), older)
	_, err := item.WriteAt([]byte("mine"), 0)
	require.NoError(t, err)
	older.gone.Store(true)
	require.NoError(t, item.Close(nil))
	item = openVersion(t, c, item, newer)
	_, err = item.ReadAt(make([]byte, 4096), size/2)
	assert.ErrorContains(t, err, "no longer has the version")
	require.NoError(t, item.Close(nil))
}

// What the downloaders of a replaced version still write is not wanted any more,
// which is not an error.
func TestOldDownloadersWriteQuietly(t *testing.T) {
	const size = 1 << 20
	_, c := newItemTestCacheHandleCaching(t, time.Minute)
	older, newer := newVersion(c, 'a', size), newVersion(c, 'b', size)
	item := graceWithSlowDownloader(t, c, older)
	log := captureLog(t, fs.SlogLevelNotice)
	pending, opened := c.HandleItem("film", 1, false), make(chan *Item)
	go func() {
		defer close(opened)
		opened <- openVersion(t, c, pending, newer)
	}()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.opens == 1 && item.fd == nil
	}, 10*time.Second, time.Millisecond)
	close(older.slow)
	reader := <-opened
	require.NotNil(t, reader)
	assert.Equal(t, "b", readLetters(t, reader, size))
	assert.Equal(t, 0, log.count("failed to download"), "lines") // the read of the closed handle can log its own end
	closeHandle(t, c, reader)
}
