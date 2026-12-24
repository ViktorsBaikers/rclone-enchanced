package vfscache

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// openedObject counts how often it is read.
type openedObject struct {
	fs.Object
	opens *int
}

func (o openedObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	*o.opens++
	return o.Object.Open(ctx, options...)
}

func punch(t *testing.T, osPath string, r ranges.Range) {
	f, err := os.OpenFile(osPath, os.O_RDWR, 0)
	require.NoError(t, err)
	require.NoError(t, unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, r.Pos, r.Size))
	require.NoError(t, f.Close())
}

// ext4 can also leave blocks which are reserved but were never written. Once they
// were read, their zeros are in memory.
func TestHolesNeverWritten(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()
	const size = 1 << 20
	_, err = f.WriteAt(bytes.Repeat([]byte("x"), size), 0)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	all, left := ranges.Ranges{{Pos: 0, Size: size}}, ranges.Ranges{{Pos: 0, Size: size / 2}}
	require.NoError(t, unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, size/2, size/2))
	require.NoError(t, unix.Fallocate(int(f.Fd()), 0, size/2, size/2))
	require.NoError(t, f.Sync())
	if data, err := unix.Seek(int(f.Fd()), size/2, unix.SEEK_DATA); err == nil && data == size/2 {
		t.Skip("this file system reports them as data")
	}
	_, err = f.ReadAt(make([]byte, size), 0)
	require.NoError(t, err)
	found, err := withoutHoles(f, all)
	require.NoError(t, err)
	assert.Equal(t, left, found)
}

// After a crash of the machine a cached file has holes where the last data did
// not reach the disk. They are fetched again, once, and nothing else is.
func TestHolesAfterPowerCut(t *testing.T) {
	const size, start, end = 1 << 20, 300 << 10, 500 << 10
	content := bytes.Repeat([]byte("film "), size/5+1)[:size]
	hole := ranges.Range{Pos: start, Size: end - start}
	for _, tc := range []struct {
		name  string
		boot  string // of the cached data
		holes []ranges.Range
		dirty bool
		fetch bool
	}{
		{"hole", "earlier", []ranges.Range{hole}, false, true},
		{"holes at both ends", "earlier", []ranges.Range{{Pos: 0, Size: 8 << 10}, {Pos: size - 8<<10, Size: 8 << 10}}, false, true},
		{"nothing left", "earlier", []ranges.Range{{Pos: 0, Size: size}}, false, true},
		{"rclone 1.76.1", "", []ranges.Range{hole}, false, true},
		{"undamaged", "earlier", nil, false, false},
		{"same run of the machine", bootID(), []ranges.Range{hole}, false, false},
		{"unsent changes", "earlier", []ranges.Range{hole}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			r.WriteObject(ctx, "f", string(content), time.Now().Add(-time.Hour))
			obj, err := c.fremote.NewObject(ctx, "f")
			require.NoError(t, err)
			var opens int
			o := openedObject{obj, &opens}
			item, _ := c.get("f")
			got := make([]byte, size)
			read := func(item *Item) {
				_, err = item.ReadAt(got, 0)
				require.NoError(t, err)
			}
			require.NoError(t, item.Open(o))
			read(item)
			if tc.dirty {
				_, err := item.WriteAt(content[:10], 0)
				require.NoError(t, err)
			}
			require.NoError(t, item.Close(nil))
			image := killImage(t)
			for _, h := range tc.holes {
				punch(t, filepath.Join(image, strings.TrimPrefix(c.toOSPath("f"), config.GetCacheDir())), h)
			}
			osPath := filepath.Join(image, strings.TrimPrefix(c.toOSPathMeta("f"), config.GetCacheDir()))
			body, err := os.ReadFile(osPath)
			require.NoError(t, err)
			require.Contains(t, string(body), bootID())
			require.NoError(t, os.WriteFile(osPath, bytes.ReplaceAll(body, []byte(bootID()), []byte(tc.boot)), 0o600))

			logs := captureLog(t, slog.LevelInfo)
			for run := range 2 {
				withImage(t, c, image, func(c *Cache) {
					item, _ := c.get("f")
					for open := range 2 {
						opens = 0
						require.NoError(t, item.Open(o))
						assert.Equal(t, tc.dirty, item.IsDirty())
						read(item)
						require.NoError(t, item.Close(nil))
						if tc.fetch && run == 0 && open == 0 {
							assert.Positive(t, opens)
						} else {
							assert.Zero(t, opens)
						}
						if tc.fetch || len(tc.holes) == 0 {
							require.True(t, bytes.Equal(content, got))
						}
					}
				})
			}
			assert.Equal(t, map[bool]int{true: 1}[tc.fetch], logs.lines("INFO+2", "are not on the disk"))
		})
	}
}
