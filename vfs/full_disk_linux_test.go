package vfs

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"math/rand"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	rfs "github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const fullDiskMode = "RCLONE_TEST_FULL_DISK"

// inOwnMounts runs the test again for each mode, where it can mount a disk of its
// own and fill it up. It returns the mode in there.
func inOwnMounts(t *testing.T, modes ...string) (mode string) {
	if mode = os.Getenv(fullDiskMode); mode != "" {
		return mode
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			cmd := exec.Command("/proc/self/exe", append(os.Args[1:], "-test.run=^"+strings.Split(t.Name(), "/")[0]+"$", "-test.v", "-test.count=1")...)
			cmd.Env = append(os.Environ(), fullDiskMode+"="+mode)
			cmd.SysProcAttr = &syscall.SysProcAttr{
				Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
				UidMappings: []syscall.SysProcIDMap{{HostID: os.Getuid(), Size: 1}},
				GidMappings: []syscall.SysProcIDMap{{HostID: os.Getgid(), Size: 1}},
			}
			out, err := cmd.CombinedOutput()
			if errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.ENOSPC) || bytes.Contains(out, []byte("--- SKIP")) {
				t.Skipf("needs a user namespace: %v", err)
			}
			require.NoError(t, err, "%s", out[max(0, len(out)-20000):])
		})
	}
	return ""
}

// smallDisk makes a cache directory on a disk of its own.
func smallDisk(t *testing.T) (cacheDir string) {
	cacheDir = t.TempDir()
	if err := syscall.Mount("tmpfs", cacheDir, "tmpfs", 0, "size=4m"); err != nil {
		t.Skipf("cannot mount: %v", err)
	}
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(cacheDir))
	t.Cleanup(func() {
		require.NoError(t, config.SetCacheDir(previous))
		require.NoError(t, syscall.Unmount(cacheDir, syscall.MNT_DETACH))
	})
	return cacheDir
}

// With a cache disk that is full of files to upload these can still be read,
// changed and uploaded, and rclone starts.
func TestFullCacheDisk(t *testing.T) {
	mode := inOwnMounts(t, "with reserve", "without reserve")
	if mode == "" {
		return
	}

	r, _, v := newHookVFS(t)
	v.Shutdown()
	cacheDir := smallDisk(t)
	putRemote(t, r, "clean", "clean contents")
	v = restartVFS(t, v, func(opt *vfscommon.Options) { opt.CachePollInterval = 60e9 })
	require.Equal(t, "clean contents", mustRead(t, v, "clean"))
	want := map[string]string{}
	for i := range 20 {
		name := fmt.Sprintf("f%d", i)
		want[name] = strings.Repeat(name, 1000)
		mustWrite(t, v, name, os.O_CREATE|os.O_WRONLY, want[name])
	}
	fill, err := os.Create(filepath.Join(cacheDir, "fill"))
	require.NoError(t, err)
	defer func() { _ = fill.Close() }()
	full := func() {
		for err == nil {
			_, err = fill.Write(make([]byte, 4096))
		}
		require.ErrorIs(t, err, syscall.ENOSPC)
		err = nil
	}
	check := func() {
		t.Helper()
		for name := range want {
			assert.Equal(t, want[name], mustRead(t, v, name))
		}
	}
	full()
	if mode == "with reserve" {
		check()
		assert.Equal(t, "clean contents", mustRead(t, v, "clean"))
		mustWrite(t, v, "f1", os.O_APPEND|os.O_WRONLY, "+")
		want["f1"] += "+"
		require.NoError(t, v.Rename("f2", "g2"))
		want["g2"] = want["f2"]
		delete(want, "f2")
		check()
		v = restartVFS(t, v)
	} else {
		// as a version leaves it that has no reserve
		v = restartVFS(t, v, func(*vfscommon.Options) {
			require.NoError(t, filepath.WalkDir(cacheDir, func(path string, d fs.DirEntry, err error) error {
				if err == nil && d.Name() == ".reserve" {
					err = os.Remove(path)
				}
				return err
			}))
			full()
		})
	}
	check()
	uploadNow(t, v)
	for name := range want {
		o, err := r.Fremote.NewObject(context.Background(), name)
		if assert.NoError(t, err) {
			assert.Equal(t, int64(len(want[name])), o.Size())
		}
		assert.Equal(t, want[name], getRemote(t, r, name))
	}
	assert.Empty(t, v.cache.Queue()["queue"])
}

var fullDiskTime = flag.Duration("full-disk-time", 2*time.Second, "how long TestDirRenameFullDisk runs")

// Folders and files are renamed while the disk of the cache is full, gets full in
// the middle or has something in the way. All contents stay, and an error tells of
// each change that did not get its new name.
func TestDirRenameFullDisk(t *testing.T) {
	mode := inOwnMounts(t, "1", "2", "3")
	if mode == "" {
		return
	}
	seed, err := strconv.ParseInt(mode, 10, 64)
	require.NoError(t, err)
	rnd := rand.New(rand.NewSource(seed))
	r, f, v := newHookVFS(t)
	v.Shutdown()
	cacheDir := smallDisk(t)
	want := map[string]string{}
	for _, name := range []string{"a/f0", "a/f1", "a/s/f2", "a/s/t/f3", "b/f4", "b/s/f5"} {
		want[name] = strings.Repeat(name, 3000)
		putRemote(t, r, name, want[name])
	}
	v = restartVFS(t, v, func(opt *vfscommon.Options) {
		opt.CacheMaxSize, opt.CachePollInterval = 512<<10, rfs.Duration(20*time.Millisecond)
	})
	uploaded := maps.Clone(want)

	filler := filepath.Join(cacheDir, "fill")
	fill := func() {
		out, err := os.OpenFile(filler, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		for _, size := range []int{4096, 1} {
			for err == nil {
				_, err = out.Write(make([]byte, size))
			}
			require.ErrorIs(t, err, syscall.ENOSPC)
			err = nil
		}
		require.NoError(t, out.Close())
	}
	dropReserve := func() {
		require.NoError(t, filepath.WalkDir(cacheDir, func(name string, d fs.DirEntry, err error) error {
			if err == nil && d.Name() == ".reserve" {
				err = os.Truncate(name, 0)
			}
			return err
		}))
	}
	check := func(got map[string]string) {
		t.Helper()
		require.Equal(t, slices.Sorted(maps.Keys(want)), slices.Sorted(maps.Keys(got)))
		for name := range want {
			require.True(t, want[name] == got[name], "contents of %q", name)
		}
	}
	names := func() []string { return slices.Sorted(maps.Keys(want)) }
	counts := map[string]int{}
	for end, n := time.Now().Add(*fullDiskTime), 0; time.Now().Before(end); n++ {
		for range 1 + rnd.Intn(3) {
			name := names()[rnd.Intn(len(want))]
			switch rnd.Intn(4) {
			case 0:
				name = path.Join(path.Dir(name), fmt.Sprint("new", n%5))
				want[name] = strings.Repeat(fmt.Sprint(n, " "), 1+rnd.Intn(3000))
				mustWrite(t, v, name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, want[name])
			case 1:
				if len(want) > 12 {
					require.NoError(t, v.Remove(name))
					delete(want, name)
					delete(uploaded, name)
				}
			default:
				add := fmt.Sprint("+", n)
				mustWrite(t, v, name, os.O_APPEND|os.O_WRONLY, add)
				want[name] += add
			}
		}
		from := names()[rnd.Intn(len(want))]
		if rnd.Intn(4) != 0 {
			from = path.Dir(from)
		}
		if from == "." {
			from = names()[0]
		}
		to := path.Join([]string{"", "a", "b"}[rnd.Intn(3)], fmt.Sprint("r", n))
		if _, err := v.Stat(path.Dir(to)); err != nil || strings.HasPrefix(to, from+"/") {
			to = path.Base(to)
		}
		block := ""
		how := []string{"free", "full", "no reserve", "full after move", "blocked after move"}[rnd.Intn(5)]
		f.hook = func(ctx context.Context, op, remote string) error {
			if op == "moved" || op == "dirmoved" {
				switch how {
				case "full after move":
					dropReserve()
					fill()
				case "blocked after move":
					block = filepath.Join(v.cache.Stats()["path"].(string), filepath.FromSlash(to))
					require.NoError(t, os.RemoveAll(block))
					require.NoError(t, os.MkdirAll(filepath.Dir(block), 0o700))
					if _, isFile := want[from]; isFile {
						require.NoError(t, os.MkdirAll(filepath.Join(block, "x"), 0o700))
						require.NoError(t, os.WriteFile(filepath.Join(block, "x", "x"), nil, 0o600))
					} else {
						require.NoError(t, os.WriteFile(block, nil, 0o600))
					}
				}
			}
			return nil
		}
		if how == "full" || how == "no reserve" {
			if how == "no reserve" {
				dropReserve()
			}
			fill()
		}
		err := v.Rename(from, to)
		f.hook = nil
		_ = os.Remove(filler)
		if block != "" {
			_ = os.RemoveAll(block)
		}

		got, _ := everyFile(t, v)
		after, left := map[string]string{}, 0
		for name, contents := range want {
			newName, moves := name, name == from || strings.HasPrefix(name, from+"/")
			if moves {
				newName = to + name[len(from):]
			}
			if _, stays := got[name]; moves && err != nil && stays {
				left++
				after[name] = contents
				if other, moved := got[newName]; moved {
					require.True(t, uploaded[name] == other, "the version on the remote of %q", name)
					after[newName] = other
				}
				continue
			}
			after[newName] = contents
		}
		want = after
		check(got)
		if err != nil {
			require.NotZero(t, left, "an error without a reason: %v", err)
		}
		counts[fmt.Sprintf("%s, error %v", how, err != nil)]++

		for name, contents := range uploaded { // it moves as a whole or not at all
			if name != from && !strings.HasPrefix(name, from+"/") {
				continue
			}
			newName := to + name[len(from):]
			if o, err := r.Fremote.NewObject(context.Background(), newName); err == nil && o != nil {
				delete(uploaded, name)
				uploaded[newName] = contents
			}
		}
		if rnd.Intn(5) == 0 {
			v = restartVFS(t, v)
			got, _ = everyFile(t, v)
			check(got)
		}
		if rnd.Intn(3) == 0 {
			uploadNow(t, v)
			got, remote := everyFile(t, v)
			check(got)
			check(remote)
			uploaded = maps.Clone(want)
		}
	}
	uploadNow(t, v)
	got, remote := everyFile(t, v)
	check(got)
	check(remote)
	t.Log("renames:", counts)
}
