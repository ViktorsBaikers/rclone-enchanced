package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// With a cache disk that is full of files to upload these can still be read,
// changed and uploaded, and rclone starts.
func TestFullCacheDisk(t *testing.T) {
	const inside = "RCLONE_TEST_FULL_DISK"
	if os.Getenv(inside) == "" {
		// Only a mount of its own can be filled up.
		for _, reserve := range []string{"with reserve", "without reserve"} {
			t.Run(reserve, func(t *testing.T) {
				cmd := exec.Command("/proc/self/exe", "-test.run=^TestFullCacheDisk$", "-test.v", "-test.timeout=60s")
				cmd.Env = append(os.Environ(), inside+"="+reserve)
				cmd.SysProcAttr = &syscall.SysProcAttr{
					Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
					UidMappings: []syscall.SysProcIDMap{{HostID: os.Getuid(), Size: 1}},
					GidMappings: []syscall.SysProcIDMap{{HostID: os.Getgid(), Size: 1}},
				}
				out, err := cmd.CombinedOutput()
				if errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.ENOSPC) || bytes.Contains(out, []byte("--- SKIP")) {
					t.Skipf("needs a user namespace: %v", err)
				}
				require.NoError(t, err, "%s", out)
			})
		}
		return
	}

	r, _, v := newHookVFS(t)
	v.Shutdown()
	cacheDir := t.TempDir()
	if err := syscall.Mount("tmpfs", cacheDir, "tmpfs", 0, "size=4m"); err != nil {
		t.Skipf("cannot mount: %v", err)
	}
	defer func() { require.NoError(t, syscall.Unmount(cacheDir, syscall.MNT_DETACH)) }()
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(cacheDir))
	defer func() { require.NoError(t, config.SetCacheDir(previous)) }()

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
	if os.Getenv(inside) == "with reserve" {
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
