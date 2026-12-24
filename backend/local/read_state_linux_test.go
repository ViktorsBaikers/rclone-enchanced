package local

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

type clockInfo struct {
	os.FileInfo
	ctime time.Time
	dev   uint64
}

func (i clockInfo) Sys() any {
	stat := *i.FileInfo.Sys().(*syscall.Stat_t)
	stat.Ctim, stat.Dev = syscall.NsecToTimespec(i.ctime.UnixNano()), i.dev
	return &stat
}

func TestAdoptHash(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(root, &stat))
	trusted := stat.Type == unix.EXT4_SUPER_MAGIC || stat.Type == unix.XFS_SUPER_MAGIC
	restore := func(name string) {
		require.NoError(t, os.Chtimes(name, time.Unix(1000, 0), time.Unix(1000, 0)))
	}
	write := func(name, data string) {
		require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o700))
		fd, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY, 0o600)
		require.NoError(t, err)
		_, err = fd.WriteString(data)
		require.NoError(t, err)
		require.NoError(t, fd.Close())
		restore(name)
	}
	read := func(o fs.Object, options ...fs.OpenOption) {
		in, err := o.Open(ctx, options...)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, in)
		require.NoError(t, err)
		require.NoError(t, in.Close())
	}
	var held *os.File
	tests := []struct {
		name  string
		opt   configmap.Simple
		fresh bool
		run   func(t *testing.T, o fs.Object, name string)
		want  bool
	}{
		{name: "unchanged", want: trusted, run: func(_ *testing.T, o fs.Object, _ string) { read(o) }},
		{name: "read in ranges", want: trusted, run: func(_ *testing.T, o fs.Object, _ string) {
			read(o, &fs.RangeOption{Start: 2, End: 3})
			read(o, &fs.RangeOption{Start: 0, End: 1})
		}},
		{name: "never read", run: func(*testing.T, fs.Object, string) {}},
		{name: "just written", fresh: true, run: func(_ *testing.T, o fs.Object, _ string) { read(o) }},
		{name: "no check updated", opt: configmap.Simple{"no_check_updated": "true"}, run: func(_ *testing.T, o fs.Object, _ string) { read(o) }},
		{name: "read again after a change", want: trusted, run: func(_ *testing.T, o fs.Object, name string) {
			read(o)
			write(name, "data")
			read(o)
			time.Sleep(2100 * time.Millisecond)
			o.(*Object).ForgetReads()
			read(o)
		}},
		{name: "changed after the read", run: func(_ *testing.T, o fs.Object, name string) {
			read(o)
			write(name, "DATA")
		}},
		{name: "changed between two reads", run: func(_ *testing.T, o fs.Object, name string) {
			read(o)
			write(name, "DATA")
			read(o)
		}},
		{name: "open for writing", run: func(t *testing.T, o fs.Object, name string) {
			var err error
			held, err = os.OpenFile(name, os.O_WRONLY, 0)
			require.NoError(t, err)
			read(o)
			require.NoError(t, held.Close())
		}},
		{name: "replaced by a rename", run: func(t *testing.T, o fs.Object, name string) {
			read(o)
			write(name+".new", "data")
			require.NoError(t, os.Rename(name+".new", name))
		}},
		{name: "part read from another folder", run: func(t *testing.T, o fs.Object, name string) {
			dir := filepath.Dir(name)
			read(o)
			require.NoError(t, os.Rename(dir, dir+".old"))
			write(name, "DATA")
			read(o)
			require.NoError(t, os.RemoveAll(dir))
			require.NoError(t, os.Rename(dir+".old", dir))
		}},
		{name: "removed", run: func(t *testing.T, o fs.Object, name string) {
			read(o)
			require.NoError(t, os.Remove(name))
		}},
	}
	files := func(name string) string { return filepath.Join(root, name, "sub", "file") }
	for _, tc := range tests {
		write(files(tc.name), "data")
	}
	time.Sleep(2100 * time.Millisecond)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name := files(tc.name)
			if tc.fresh {
				write(name, "data")
			}
			f, err := NewFs(ctx, "local", filepath.Join(root, tc.name), tc.opt)
			require.NoError(t, err)
			o, err := f.NewObject(ctx, "sub/file")
			require.NoError(t, err)
			tc.run(t, o, name)
			local := o.(*Object)
			assert.False(t, local.AdoptHash(hash.MD5, "adopted", 5), "another size")
			assert.Equal(t, tc.want, local.AdoptHash(hash.MD5, "adopted", 4))
			if tc.want {
				got, err := o.Hash(ctx, hash.MD5)
				require.NoError(t, err)
				assert.Equal(t, "adopted", got)
				write(name, "DATA")
				got, err = o.Hash(ctx, hash.MD5)
				require.NoError(t, err)
				assert.NotEqual(t, "adopted", got, "a change with the old time is seen")
			}
		})
	}

	t.Run("clock and device", func(t *testing.T) {
		fd, err := os.Open(files("never read"))
		require.NoError(t, err)
		defer func() { require.NoError(t, fd.Close()) }()
		info, err := fd.Stat()
		require.NoError(t, err)
		assert.Equal(t, trusted, showsEveryChange(fd, info))
		device := info.Sys().(*syscall.Stat_t).Dev
		old := time.Now().Add(-time.Hour)
		assert.Equal(t, trusted, showsEveryChange(fd, clockInfo{info, old, device}))
		assert.False(t, showsEveryChange(fd, clockInfo{info, time.Now().Add(time.Hour), device}), "set back")
		assert.False(t, showsEveryChange(fd, clockInfo{info, time.Now().Add(-1500 * time.Millisecond), device}), "could be the same second")
		assert.False(t, showsEveryChange(fd, clockInfo{info, old, unix.Mkdev(0, 40)}), "9p with the type of its server")
	})
}
