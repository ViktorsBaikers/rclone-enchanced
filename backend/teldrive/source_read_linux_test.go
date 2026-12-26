package teldrive

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	mathrand "math/rand"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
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
// again before it completes, and rclone does so after that to check the copy,
// unless hashed: it has the hash of the one stream it sent, or wants no check.
func readOnce(t *testing.T, dir string, hashed bool) float64 {
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(dir, &stat))
	switch stat.Type {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC:
		return 1
	}
	if hashed {
		return 2
	}
	return 3
}

func uploadSource(ctx context.Context, t *testing.T) (dir string, src fs.Object, data []byte) {
	data = make([]byte, 3*tdhash.BlockSize+5)
	_, err := rand.Read(data)
	require.NoError(t, err)
	src = wrapSource(ctx, t, data)
	return src.Fs().Root(), src, data
}

// settledRuns are subtests whose files exist already, so that all of them get
// old in one wait.
type settledRuns []func()

func (runs settledRuns) run() {
	time.Sleep(settled)
	for _, run := range runs {
		run()
	}
}

// An upload reads a local file once if the file system shows that nobody
// changed it. A file that is too young for that is read again before the upload
// completes, and rclone reads it a third time if it is still too young then.
func TestUploadReadsSourceOnce(t *testing.T) {
	var later settledRuns
	defer func() { later.run() }()
	for _, tc := range []struct {
		name   string
		hashed bool // see readOnce
		fresh  bool
		slow   bool // the upload takes longer than the file is young
		setup  func(ci *fs.ConfigInfo, f *Fs)
	}{
		{name: "parts in parallel", setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff = 1 }},
		{name: "one stream", hashed: true, setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadStreams = 0 }},
		{name: "encrypted", setup: func(ci *fs.ConfigInfo, f *Fs) { ci.MultiThreadCutoff, f.opt.EncryptFiles = 1, true }},
		{name: "ignore checksum", hashed: true, setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff, ci.IgnoreChecksum = 1, true }},
		{name: "just written", fresh: true, setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff = 1 }},
		{name: "just written, slow", fresh: true, slow: true, setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadCutoff = 1 }},
	} {
		for _, move := range []bool{false, true} {
			var dir string
			var src fs.Object
			var data []byte
			run := func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				f := s.plain(ctx, "", false)
				tc.setup(fs.GetConfig(ctx), f)
				if tc.fresh {
					dir, src, data = uploadSource(ctx, t)
				}
				want := readOnce(t, dir, tc.hashed)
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
			}
			name := tc.name + map[bool]string{true: "/move", false: "/copy"}[move]
			if tc.fresh {
				t.Run(name, run)
				continue
			}
			dir, src, data = uploadSource(wrapContext(t), t)
			later = append(later, func() { t.Run(name, run) })
		}
	}
}

// A file that changes during the upload is not published, whatever its name,
// size and times say, and a move does not delete it.
func TestUploadRefusesChangedSource(t *testing.T) {
	var later settledRuns
	defer func() { later.run() }()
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
		before func(name string) (mapped []byte)
		during func(t *testing.T, name string, mapped []byte)
	}{
		{name: "time restored", during: func(t *testing.T, name string, _ []byte) {
			change(t, name)
			times(t, name)
		}},
		{name: "replaced by a rename", during: func(t *testing.T, name string, _ []byte) {
			data, err := os.ReadFile(name)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(name+".new", data, 0o600))
			change(t, name+".new")
			times(t, name+".new")
			require.NoError(t, os.Rename(name+".new", name))
		}},
		{name: "written through an old mapping", before: func(name string) []byte {
			fd, err := os.OpenFile(name, os.O_RDWR, 0)
			require.NoError(t, err)
			mapped, err := unix.Mmap(int(fd.Fd()), 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
			require.NoError(t, err)
			require.NoError(t, fd.Close())
			t.Cleanup(func() { _ = unix.Munmap(mapped) })
			mapped[4095] = 'a' // the page is dirty now, so the next write does not move the time
			return mapped
		}, during: func(_ *testing.T, _ string, mapped []byte) { copy(mapped, "CHANGED") }},
	} {
		for _, settle := range []bool{false, true} {
			for _, streams := range []int{0, 4} {
				for _, ignore := range []bool{false, true} {
					dir := t.TempDir()
					name := filepath.Join(dir, "source")
					require.NoError(t, os.WriteFile(name, bytes.Repeat([]byte("a"), 3*tdhash.BlockSize+5), 0o600))
					var mapped []byte
					if tc.before != nil {
						mapped = tc.before(name)
					}
					times(t, name)
					run := func(t *testing.T) {
						ctx, s := wrapContext(t), newWrapServer(t)
						ctx = accounting.WithStatsGroup(ctx, t.Name())
						ci := fs.GetConfig(ctx)
						ci.LowLevelRetries, ci.MultiThreadCutoff, ci.MultiThreadStreams, ci.IgnoreChecksum = 1, 1, streams, ignore
						f := s.plain(ctx, "", false)
						local, err := fs.NewFs(ctx, dir)
						require.NoError(t, err)
						src, err := local.NewObject(ctx, "source")
						require.NoError(t, err)
						var once sync.Once
						s.onPart = func(_, part int) {
							if part == 1 {
								once.Do(func() { tc.during(t, name, mapped) })
							}
						}
						_, err = operations.Move(ctx, f, nil, "film", src)
						require.Error(t, err)
						assert.Zero(t, s.dones, "published")
						now, err := os.ReadFile(name)
						require.NoError(t, err, "the changed source is gone")
						assert.True(t, bytes.HasPrefix(now, []byte("CHANGED")))
					}
					title := fmt.Sprintf("%s/settled=%t/streams=%d/ignore checksum=%t", tc.name, settle, streams, ignore)
					if settle {
						later = append(later, func() { t.Run(title, run) })
					} else {
						t.Run(title, run)
					}
				}
			}
		}
	}
}

// A file that changes when the server has it, but before the move deletes it, is
// not deleted. A write through an old mapping changes none of its times: with one
// stream nobody sees it, because rclone keeps the hash that it makes on the way.
func TestMoveKeepsLateChange(t *testing.T) {
	var later settledRuns
	defer func() { later.run() }()
	for _, tc := range []string{"old mapping", "old mapping, just written", "old mapping, tmpfs", "write", "write, times restored"} {
		for _, streams := range []int{0, 4} {
			if streams == 0 && strings.HasPrefix(tc, "old mapping") {
				continue
			}
			dir := t.TempDir()
			if strings.HasSuffix(tc, "tmpfs") {
				var err error
				dir, err = os.MkdirTemp("/dev/shm", "rclone-test")
				if err != nil {
					t.Logf("%s not tested: %v", tc, err)
					continue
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
				t.Cleanup(func() { assert.NoError(t, unix.Munmap(mapped)) })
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
			run := func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				fs.GetConfig(ctx).MultiThreadCutoff, fs.GetConfig(ctx).MultiThreadStreams = 1, streams
				f := s.plain(ctx, "", false)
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
			}
			title := fmt.Sprintf("%s/streams=%d", tc, streams)
			if strings.HasSuffix(tc, "just written") {
				t.Run(title, run)
			} else {
				later = append(later, func() { t.Run(title, run) })
			}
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
			dir, src, data := uploadSource(ctx, t)
			s.failPart = func(_, part int) bool { return part == 3 }
			_, err := operations.Copy(ctx, s.plain(ctx, "", false), nil, "film", src)
			require.Error(t, err)
			s.acceptParts()
			if changed {
				name := filepath.Join(dir, "source")
				data = append([]byte("CHANGED"), data[7:]...)
				require.NoError(t, os.WriteFile(name, data, 0o600))
				require.NoError(t, os.Chtimes(name, time.Unix(1000, 0), time.Unix(1000, 0)))
			}
			time.Sleep(settled)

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
			assert.InDelta(t, readOnce(t, dir, true), reads()+1-sent, 0.1)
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
	opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(100*time.Millisecond)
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
				time.Sleep(300 * time.Millisecond) // the upload goes on for a while with the writer still there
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

// A program sets the time of a file while the mount uploads it. The file still
// arrives, with that time, also if rclone ends in between.
func TestWriteBackOfTouchedFile(t *testing.T) {
	for _, restarts := range []bool{false, true} {
		t.Run(fmt.Sprintf("restarts=%t", restarts), func(t *testing.T) {
			s := newWrapServer(t)
			sending := make(chan struct{})
			goOn := sync.OnceFunc(func() { close(sending) })
			touched := make(chan struct{})
			s.onPart = func(_, _ int) {
				goOn()
				<-touched
			}
			v, restart := writeBackMount(t, s, func() {})
			s.loseDone, s.dropDone = nil, nil
			data := bytes.Repeat([]byte("film"), tdhash.BlockSize/2)
			require.NoError(t, v.WriteFile("film", data, 0o600))
			<-sending
			want := time.Unix(2000, 0)
			require.NoError(t, v.Chtimes("film", want, want))
			close(touched)
			if restarts {
				v = restart()
			}
			s.eventually("film", data)
			require.Eventually(t, func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.at("film").ModTime.Equal(want)
			}, 5*time.Second, 20*time.Millisecond)
			fi, err := v.Stat("film")
			require.NoError(t, err)
			assert.Equal(t, want.Unix(), fi.ModTime().Unix())
		})
	}
}

// A folder is renamed over an empty one while the mount uploads a file in it.
// It stays the same folder on the server, with its shares, not a merged copy.
func TestWriteBackOfFolderOverEmptyOne(t *testing.T) {
	s := newWrapServer(t)
	sending, renamed := make(chan struct{}), make(chan struct{})
	goOn := sync.OnceFunc(func() { close(sending) })
	s.onPart = func(_, _ int) {
		goOn()
		<-renamed
	}
	v, _ := writeBackMount(t, s, func() {})
	s.loseDone = nil
	require.NoError(t, v.Mkdir("from", 0o700))
	require.NoError(t, v.Mkdir("to", 0o700))
	data := bytes.Repeat([]byte("film"), tdhash.BlockSize/2)
	require.NoError(t, v.WriteFile("from/film", data, 0o600))
	<-sending
	s.mu.Lock()
	id := s.at("from").Id
	s.mu.Unlock()
	require.NoError(t, v.Rename("from", "to"))
	close(renamed)
	_, err := v.Stat("to/film")
	require.NoError(t, err)
	s.eventually("to/film", data)
	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Equal(t, id, s.at("to").Id)
}

// A film is replaced on the server just after a program closed it. The next
// program gets the new one, although the mount still has the old one at hand.
func TestReadOfReplacedFile(t *testing.T) {
	s := newWrapServer(t)
	v, _ := writeBackMount(t, s, func() {})
	for i, data := range [][]byte{bytes.Repeat([]byte("old"), 100_000), []byte("new"), bytes.Repeat([]byte("third"), 100_000)} {
		s.mu.Lock()
		s.store("", "film", time.Unix(int64(1000+i), 0), data)
		s.mu.Unlock()
		root, err := v.Root()
		require.NoError(t, err)
		root.ForgetAll()
		got, err := v.ReadFile("film")
		require.NoError(t, err)
		assert.True(t, bytes.Equal(data, got), "version %d", i)
	}
}

// One file is written again at random moments with the same size and time, by a
// mount that restarts, on a server that loses requests and answers. Whatever
// happens, the last content arrives, after the older ones, and replaces them.
func TestWriteBackOfRewrittenFile(t *testing.T) {
	for seed := range int64(6) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) { writeBackOfRewrittenFile(t, seed) })
	}
}

func writeBackOfRewrittenFile(t *testing.T, seed int64) {
	// It once stood still for four minutes, and nothing told where.
	stuck := time.AfterFunc(time.Minute, func() { _ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2) })
	defer stuck.Stop()
	cacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
	var mu sync.Mutex
	random, calm := mathrand.New(mathrand.NewSource(seed)), false
	below := func(n int) int {
		mu.Lock()
		defer mu.Unlock()
		if calm {
			return n - 1
		}
		return random.Intn(n)
	}
	s := newWrapServer(t)
	s.failPart = func(_, _ int) bool { return below(8) == 0 }
	s.loseDone = func(int) bool { return below(3) == 0 }
	s.dropDone = func(int) bool { return below(4) == 0 }
	s.loseNew = func(string) bool { return below(4) == 0 }
	s.beforeDone = func(int) { time.Sleep(time.Duration(below(100)) * time.Millisecond) }
	s.onDelete = func(session int) int {
		switch below(4) {
		case 0:
			return 503
		case 1: // the session ends, but the answer is lost
			if session := s.sessions[s.order[session-1]]; session.State == "open" {
				session.State = "aborted"
			}
			return 503
		}
		return 0
	}
	mount := func() *vfs.VFS {
		ctx := wrapContext(t)
		fs.GetConfig(ctx).MultiThreadCutoff, fs.GetConfig(ctx).LowLevelRetries = 1, 2
		opt := vfscommon.Opt
		opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(20*time.Millisecond)
		return vfs.New(ctx, s.plain(ctx, "", false), &opt)
	}
	v := mount()
	defer func() { v.Shutdown() }()
	stamp := func(version int) []byte { return fmt.Appendf(nil, "%08d", version) }
	offsets := []int64{0, tdhash.BlockSize, 2 * tdhash.BlockSize}
	const versions = 4
	for version := range versions {
		fh, err := v.OpenFile("film", os.O_RDWR|os.O_CREATE, 0o600)
		require.NoError(t, err)
		if version == 0 {
			require.NoError(t, fh.Truncate(3*tdhash.BlockSize+5))
		}
		for _, offset := range offsets {
			_, err = fh.WriteAt(stamp(version), offset)
			require.NoError(t, err)
		}
		require.NoError(t, fh.Close())
		require.NoError(t, v.Chtimes("film", time.Unix(1000, 0), time.Unix(1000, 0)))
		time.Sleep(time.Duration(below(300)) * time.Millisecond)
		if below(3) == 0 {
			v.Shutdown()
			v = mount()
		}
	}
	mu.Lock()
	calm = true
	mu.Unlock()
	assert.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		file := s.at("film")
		return file != nil && bytes.HasPrefix(s.content[file.Id], stamp(versions-1))
	}, 20*time.Second, 20*time.Millisecond, "the last content did not arrive")
	s.mu.Lock()
	defer s.mu.Unlock()
	var last []byte
	active := 0
	for _, id := range s.stored {
		data := s.content[id]
		for _, offset := range offsets {
			assert.Equal(t, string(data[:8]), string(data[offset:offset+8]), "mixed content was published")
		}
		assert.Negative(t, bytes.Compare(last, data[:8]), "%s was stored after %s", data[:8], last)
		last = data[:8]
		if s.files[id].Status == "active" {
			active++
		}
	}
	assert.Equal(t, 1, active)
}

// The server still stores a part of the older content while the mount goes on with
// the same session for the newer content, and so refuses that part. The mount sends
// the newer content in a new session soon.
func TestWriteBackLatePart(t *testing.T) {
	cacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(cacheDir)) })
	s := newWrapServer(t)
	var calls atomic.Int32
	first, late := make(chan struct{}), make(chan struct{})
	stored := func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.sessions[s.order[0]].parts[1] != nil
	}
	s.onPart = func(session, part int) {
		if session != 1 || part != 1 {
			return
		}
		switch calls.Add(1) {
		case 1:
			close(first)
			<-late
		case 2:
			close(late)
			for !stored() {
				time.Sleep(time.Millisecond)
			}
		}
	}
	ctx, opt := wrapContext(t), vfscommon.Opt
	fs.GetConfig(ctx).MultiThreadCutoff = 1
	opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(20*time.Millisecond)
	v := vfs.New(ctx, s.plain(ctx, "", false), &opt)
	defer v.Shutdown()
	data := bytes.Repeat([]byte("old "), tdhash.BlockSize/2)
	write := func() {
		require.NoError(t, v.WriteFile("film", data, 0o600))
		require.NoError(t, v.Chtimes("film", time.Unix(1000, 0), time.Unix(1000, 0)))
	}
	write()
	<-first
	copy(data, "new ")
	started := time.Now()
	write()
	s.eventually("film", data)
	assert.Less(t, time.Since(started), 10*time.Second)
	assert.GreaterOrEqual(t, calls.Load(), int32(2))
	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Len(t, s.stored, 1)
}
