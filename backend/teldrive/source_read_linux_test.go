package teldrive

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// settled is the age of a file whose next change can not repeat its ctime.
const settled = 2100 * time.Millisecond

// sourceReads returns how often this process read size bytes from files since
// the call, without the size bytes that the test server read from the network.
func sourceReads(t *testing.T, size int) func() float64 {
	read := func() (n int64) {
		stat, err := os.ReadFile("/proc/self/io")
		require.NoError(t, err)
		_, err = fmt.Sscanf(string(stat), "rchar: %d", &n)
		require.NoError(t, err)
		return n
	}
	start := read()
	return func() float64 { return float64(read()-start)/float64(size) - 1 }
}

// readOnce is how often an upload reads a file in dir that nobody changes: only
// some file systems show every change. On the others the upload reads the file
// again before it completes, and rclone does so after that.
func readOnce(t *testing.T, dir string) float64 {
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(dir, &stat))
	switch stat.Type {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC:
		return 1
	}
	return 3
}

func uploadSource(ctx context.Context, t *testing.T, settle bool) (dir string, src fs.Object, data []byte) {
	data = make([]byte, 3*tdhash.BlockSize+5)
	_, err := rand.Read(data)
	require.NoError(t, err)
	src = wrapSource(ctx, t, data)
	if settle {
		time.Sleep(settled)
	}
	return src.Fs().Root(), src, data
}

// An upload reads a local file once if the file system shows that nobody
// changed it. A file that is too young for that is read again before the upload
// completes, and rclone reads it a third time if it is still too young then.
func TestUploadReadsSourceOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fresh bool
		slow  bool // the upload takes longer than the file is young
		setup func(ci *fs.ConfigInfo, f *Fs)
	}{
		{name: "parts in parallel", setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff = 1 }},
		{name: "one stream", setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadStreams = 0 }},
		{name: "encrypted", setup: func(ci *fs.ConfigInfo, f *Fs) { ci.MultiThreadCutoff, f.opt.EncryptFiles = 1, true }},
		{name: "ignore checksum", setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff, ci.IgnoreChecksum = 1, true }},
		{name: "just written", fresh: true, setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff = 1 }},
		{name: "just written, slow", fresh: true, slow: true, setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff = 1 }},
	} {
		for _, move := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{true: "/move", false: "/copy"}[move], func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				f := s.plain(ctx, "", false)
				tc.setup(fs.GetConfig(ctx), f)
				dir, src, data := uploadSource(ctx, t, !tc.fresh)
				want := readOnce(t, dir)
				switch {
				case tc.slow:
					want = min(want+1, 3)
					s.onPart = func(_, _ int) { time.Sleep(settled) }
				case tc.fresh:
					want = 3
				}
				reads := sourceReads(t, len(data))
				var err error
				if move {
					_, err = operations.Move(ctx, f, nil, "film", src)
				} else {
					_, err = operations.Copy(ctx, f, nil, "film", src)
				}
				require.NoError(t, err)
				assert.InDelta(t, want, reads(), 0.1)
				requireWrapped(ctx, t, f, map[string][]byte{"film": data})
				_, err = os.Stat(filepath.Join(dir, "source"))
				assert.Equal(t, move, os.IsNotExist(err), "%v", err)
			})
		}
	}
}

// A file that changes during the upload is not published, whatever its name,
// size and times say, and a move does not delete it.
func TestUploadRefusesChangedSource(t *testing.T) {
	var mapped []byte
	change := func(t *testing.T, name string) {
		fd, err := os.OpenFile(name, os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = fd.WriteAt([]byte("CHANGED"), 0)
		require.NoError(t, err)
		require.NoError(t, fd.Close())
	}
	times := func(t *testing.T, name string) {
		require.NoError(t, os.Chtimes(name, time.Unix(1000, 0), time.Unix(1000, 0)))
	}
	for _, tc := range []struct {
		name   string
		before func(t *testing.T, name string)
		during func(t *testing.T, name string)
	}{
		{name: "time restored", during: func(t *testing.T, name string) {
			change(t, name)
			times(t, name)
		}},
		{name: "replaced by a rename", during: func(t *testing.T, name string) {
			data, err := os.ReadFile(name)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(name+".new", data, 0o600))
			change(t, name+".new")
			times(t, name+".new")
			require.NoError(t, os.Rename(name+".new", name))
		}},
		{name: "written through an old mapping", before: func(t *testing.T, name string) {
			fd, err := os.OpenFile(name, os.O_RDWR, 0)
			require.NoError(t, err)
			mapped, err = unix.Mmap(int(fd.Fd()), 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
			require.NoError(t, err)
			require.NoError(t, fd.Close())
			t.Cleanup(func() { _ = unix.Munmap(mapped) })
			mapped[4095] = 'a' // the page is dirty now, so the next write does not move the time
		}, during: func(*testing.T, string) { copy(mapped, "CHANGED") }},
	} {
		for _, settle := range []bool{false, true} {
			for _, streams := range []int{0, 4} {
				for _, ignore := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/settled=%t/streams=%d/ignore checksum=%t", tc.name, settle, streams, ignore), func(t *testing.T) {
						ctx, s := wrapContext(t), newWrapServer(t)
						ctx = accounting.WithStatsGroup(ctx, t.Name())
						ci := fs.GetConfig(ctx)
						ci.LowLevelRetries, ci.MultiThreadCutoff, ci.MultiThreadStreams, ci.IgnoreChecksum = 1, 1, streams, ignore
						f := s.plain(ctx, "", false)
						dir := t.TempDir()
						name := filepath.Join(dir, "source")
						data := bytes.Repeat([]byte("a"), 3*tdhash.BlockSize+5)
						require.NoError(t, os.WriteFile(name, data, 0o600))
						if tc.before != nil {
							tc.before(t, name)
						}
						times(t, name)
						if settle {
							time.Sleep(settled)
						}
						local, err := fs.NewFs(ctx, dir)
						require.NoError(t, err)
						src, err := local.NewObject(ctx, "source")
						require.NoError(t, err)
						var once sync.Once
						s.onPart = func(_, part int) {
							if part == 1 {
								once.Do(func() { tc.during(t, name) })
							}
						}
						_, err = operations.Move(ctx, f, nil, "film", src)
						require.Error(t, err)
						assert.Zero(t, s.dones, "published")
						now, err := os.ReadFile(name)
						require.NoError(t, err, "the changed source is gone")
						assert.True(t, bytes.HasPrefix(now, []byte("CHANGED")))
					})
				}
			}
		}
	}
}

// A file that changes when the server has it, but before the move deletes it, is
// not deleted. A write through an old mapping changes none of its times: with one
// stream nobody sees it, because rclone keeps the hash that it makes on the way.
func TestMoveKeepsLateChange(t *testing.T) {
	for _, tc := range []string{"old mapping", "old mapping, just written", "old mapping, tmpfs", "write", "write, times restored"} {
		for _, streams := range []int{0, 4} {
			if streams == 0 && strings.HasPrefix(tc, "old mapping") {
				continue
			}
			t.Run(fmt.Sprintf("%s/streams=%d", tc, streams), func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				fs.GetConfig(ctx).MultiThreadCutoff, fs.GetConfig(ctx).MultiThreadStreams = 1, streams
				f := s.plain(ctx, "", false)
				dir := t.TempDir()
				if strings.HasSuffix(tc, "tmpfs") {
					var err error
					dir, err = os.MkdirTemp("/dev/shm", "rclone-test")
					if err != nil {
						t.Skip(err)
					}
					t.Cleanup(func() { assert.NoError(t, os.RemoveAll(dir)) })
				}
				name := filepath.Join(dir, "source")
				require.NoError(t, os.WriteFile(name, bytes.Repeat([]byte("a"), 3*tdhash.BlockSize+5), 0o600))
				fd, err := os.OpenFile(name, os.O_RDWR, 0)
				require.NoError(t, err)
				restore := func() { assert.NoError(t, os.Chtimes(name, time.Unix(1000, 0), time.Unix(1000, 0))) }
				change := func() {
					fd, err := os.OpenFile(name, os.O_WRONLY, 0)
					if !assert.NoError(t, err) {
						return
					}
					_, err = fd.WriteAt([]byte("X"), 3*tdhash.BlockSize)
					assert.NoError(t, err)
					assert.NoError(t, fd.Close())
				}
				switch {
				case strings.HasPrefix(tc, "old mapping"):
					mapped, err := unix.Mmap(int(fd.Fd()), 3*tdhash.BlockSize, 5, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
					require.NoError(t, err)
					defer func() { assert.NoError(t, unix.Munmap(mapped)) }()
					mapped[1] = 'b' // the page is dirty now, so the next write does not move the time
					change = func() { mapped[0] = 'X' }
				case strings.HasSuffix(tc, "restored"):
					write := change
					change = func() {
						write()
						restore()
					}
				}
				require.NoError(t, fd.Close())
				restore()
				if !strings.HasSuffix(tc, "just written") {
					time.Sleep(settled)
				}
				local, err := fs.NewFs(ctx, dir)
				require.NoError(t, err)
				src, err := local.NewObject(ctx, "source")
				require.NoError(t, err)
				s.onDone = change
				_, err = operations.Move(ctx, f, nil, "film", src)
				assert.Error(t, err)
				assert.Equal(t, 1, s.dones)
				now, err := os.ReadFile(name)
				require.NoError(t, err, "the change is lost with the source")
				assert.Equal(t, byte('X'), now[3*tdhash.BlockSize])
			})
		}
	}
}

// The parts an earlier process sent prove nothing about the file now: their
// bytes are read again by the upload that uses them, and count as its reads.
func TestResumedUploadReadsWholeSource(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed=%t", changed), func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			ci := fs.GetConfig(ctx)
			ci.LowLevelRetries, ci.MultiThreadStreams = 1, 0
			dir, src, data := uploadSource(ctx, t, true)
			s.failPart = func(_, part int) bool { return part == 3 }
			_, err := operations.Copy(ctx, s.plain(ctx, "", false), nil, "film", src)
			require.Error(t, err)
			s.failPart = nil
			if changed {
				name := filepath.Join(dir, "source")
				data = append([]byte("CHANGED"), data[7:]...)
				require.NoError(t, os.WriteFile(name, data, 0o600))
				require.NoError(t, os.Chtimes(name, time.Unix(1000, 0), time.Unix(1000, 0)))
				time.Sleep(settled)
			}

			ctx = wrapContext(t) // another process
			fs.GetConfig(ctx).LowLevelRetries, fs.GetConfig(ctx).MultiThreadStreams = 1, 0
			again, err := fs.NewFs(ctx, dir)
			require.NoError(t, err)
			src, err = again.NewObject(ctx, "source")
			require.NoError(t, err)
			reads := sourceReads(t, len(data))
			f := s.plain(ctx, "", false)
			_, err = operations.Copy(ctx, f, nil, "film", src)
			if changed {
				require.ErrorContains(t, err, "does not match source")
				assert.Zero(t, s.dones)
				return
			}
			require.NoError(t, err)
			assert.Positive(t, s.resumed)
			// two of the three full parts were not sent again
			sent := float64(len(data)-2*tdhash.BlockSize) / float64(len(data))
			assert.InDelta(t, readOnce(t, dir), reads()+1-sent, 0.1)
			requireWrapped(ctx, t, f, map[string][]byte{"film": data})
		})
	}
}

// A stream of unknown size has no source that could be checked.
func TestUploadUnknownSize(t *testing.T) {
	ctx, s := wrapContext(t), newWrapServer(t)
	f := s.plain(ctx, "", false)
	data := bytes.Repeat([]byte("s"), tdhash.BlockSize+5)
	_, err := operations.Rcat(ctx, f, "stream", io.NopCloser(bytes.NewReader(data)), time.Unix(1000, 0), nil)
	require.NoError(t, err)
	requireWrapped(ctx, t, f, map[string][]byte{"stream": data})
}

// The mount uploads a cached file while somebody writes to it: the mixed bytes
// are never published, and the new content is uploaded afterwards.
func TestWriteBackOfFileInUse(t *testing.T) {
	for _, restored := range []bool{false, true} {
		t.Run(fmt.Sprintf("time restored=%t", restored), func(t *testing.T) { writeBackOfFileInUse(t, restored) })
	}
}

func writeBackOfFileInUse(t *testing.T, restored bool) {
	cacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
	ctx, s := wrapContext(t), newWrapServer(t)
	fs.GetConfig(ctx).MultiThreadCutoff = 1
	f := s.plain(ctx, "", false)
	opt := vfscommon.Opt
	opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(1200*time.Millisecond)
	v := vfs.New(ctx, f, &opt)
	defer func() { assert.NoError(t, v.CleanUp()) }()
	defer v.Shutdown()

	old := bytes.Repeat([]byte("a"), 3*tdhash.BlockSize+5)
	var once sync.Once
	changed := make(chan struct{})
	s.onPart = func(_, part int) {
		if part != 1 {
			return
		}
		once.Do(func() {
			defer close(changed)
			fh, err := v.OpenFile("film", os.O_RDWR, 0o600)
			if !assert.NoError(t, err) {
				return
			}
			_, err = fh.WriteAt([]byte("CHANGED"), 0)
			assert.NoError(t, err)
			go func() {
				time.Sleep(time.Second) // the upload goes on for a while with the writer still there
				assert.NoError(t, fh.Close())
				if restored { // the parts sent before belong to a file with the same size and time
					assert.NoError(t, v.Chtimes("film", time.Unix(1000, 0), time.Unix(1000, 0)))
				}
			}()
		})
	}
	fh, err := v.OpenFile("film", os.O_CREATE|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fh.Write(old)
	require.NoError(t, err)
	require.NoError(t, fh.Close())
	require.NoError(t, v.Chtimes("film", time.Unix(1000, 0), time.Unix(1000, 0)))
	<-changed
	want := tdhash.SumString(append([]byte("CHANGED"), old[7:]...))
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		file := s.at("film")
		return file != nil && file.Hash.Value == want
	}, 15*time.Second, 20*time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, file := range s.files {
		if strings.HasPrefix(file.Name, "film") {
			assert.Contains(t, []string{want, tdhash.SumString(old)}, file.Hash.Value, "mixed bytes were published")
		}
	}
}
