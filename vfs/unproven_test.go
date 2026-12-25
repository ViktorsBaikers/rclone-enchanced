package vfs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cachePaths returns the data file and the metadata file of name in the cache.
func cachePaths(t *testing.T, name string) (data, meta string) {
	t.Helper()
	found := map[string]string{}
	for _, dir := range []string{"vfs", "vfsMeta"} {
		require.NoError(t, filepath.Walk(filepath.Join(config.GetCacheDir(), dir), func(path string, fi os.FileInfo, err error) error {
			if err == nil && !fi.IsDir() && filepath.Base(path) == name {
				found[dir] = path
			}
			return err
		}))
		require.Contains(t, found, dir)
	}
	return found["vfs"], found["vfsMeta"]
}

// editCached makes the cache of name have data and metadata changed by edit.
func editCached(t *testing.T, name string, data []byte, edit func(info *vfscache.Info)) {
	t.Helper()
	dataPath, metaPath := cachePaths(t, name)
	var info vfscache.Info
	body, err := os.ReadFile(metaPath)
	require.NoError(t, err)
	require.NoError(t, json.NewDecoder(bytes.NewReader(body)).Decode(&info))
	edit(&info)
	body, err = json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath, body, 0o600))
	require.NoError(t, os.WriteFile(dataPath, data, 0o600))
}

// A cached file without unsent changes is only used if its data is proven to be
// that of the file on the remote. rclone 1.76.1 can leave one of 0 bytes and
// without a fingerprint.
func TestUnprovenCachedData(t *testing.T) {
	remote := bytes.Repeat([]byte("remote 0123456789"), 300)
	wrong := bytes.Repeat([]byte("?"), 2*len(remote))
	size := int64(len(remote))
	for _, shape := range []struct {
		name   string
		data   []byte
		ranges int64 // the cached part
		proven bool  // with the fingerprint of the remote file
	}{
		{name: "empty"},
		{name: "empty, fingerprint", proven: true},
		{name: "part", data: wrong[:1000]},
		{name: "part, ranges", data: wrong[:1000], ranges: 1000},
		{name: "part, ranges, fingerprint", data: remote[:1000], ranges: 1000, proven: true},
		{name: "whole, ranges", data: wrong[:size], ranges: size},
		{name: "longer, ranges", data: wrong, ranges: 2 * size},
		{name: "longer, ranges, fingerprint", data: append(remote[:size:size], wrong[:9]...), ranges: size + 9, proven: true},
	} {
		for _, op := range []string{"read", "append", "change", "truncate", "rename", "rename and append", "modtime"} {
			t.Run(shape.name+"/"+op, func(t *testing.T) {
				r, _, v := newHookVFS(t)
				putRemote(t, r, "f", string(remote))
				assert.Equal(t, string(remote), mustRead(t, v, "f"))
				v.Shutdown()
				editCached(t, "f", shape.data, func(info *vfscache.Info) {
					require.NotEmpty(t, info.Fingerprint)
					if !shape.proven {
						info.Fingerprint = ""
					}
					info.Size, info.Rs = int64(len(shape.data)), nil
					if shape.ranges > 0 {
						info.Rs.Insert(ranges.Range{Size: shape.ranges})
					}
				})
				v = restartVFS(t, v)

				name, want := "f", string(remote)
				fi, err := v.Stat(name)
				require.NoError(t, err)
				assert.Equal(t, size, fi.Size())
				switch op {
				case "rename", "rename and append":
					name = "g"
					require.NoError(t, v.Rename("f", name))
				case "modtime":
					require.NoError(t, v.Chtimes(name, time.Now(), time.Now().Add(-time.Minute)))
				}
				switch op {
				case "append", "rename and append":
					mustWrite(t, v, name, os.O_WRONLY|os.O_APPEND, "END")
					want += "END"
				case "change":
					h, err := v.OpenFile(name, os.O_RDWR, 0)
					require.NoError(t, err)
					_, err = h.WriteAt([]byte("CHANGED"), 2000)
					require.NoError(t, err)
					require.NoError(t, h.Close())
					want = want[:2000] + "CHANGED" + want[2007:]
				case "truncate":
					mustWrite(t, v, name, os.O_WRONLY|os.O_TRUNC, "new")
					want = "new"
				}
				assert.Equal(t, want, mustRead(t, v, name))
				uploadNow(t, v)
				assert.Equal(t, want, getRemote(t, r, name))
				v = restartVFS(t, v)
				assert.Equal(t, want, mustRead(t, v, name))
			})
		}
	}
}

// Without the remote such a file gives an error, not zeros or nothing.
func TestUnprovenCachedDataWithoutRemote(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "f", "0123456789")
	assert.Equal(t, "0123456789", mustRead(t, v, "f"))
	v.Shutdown()
	data, meta := cachePaths(t, "f")
	require.NoError(t, os.WriteFile(data, nil, 0600))
	require.NoError(t, os.WriteFile(meta, []byte(`{}`), 0600))
	v = restartVFS(t, v)
	_, err := v.Stat("f")
	require.NoError(t, err)
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "open" || op == "lookup" {
			return fs.ErrorPermissionDenied
		}
		return nil
	}
	h, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	n, err := h.Read(make([]byte, 10))
	assert.Zero(t, n)
	assert.ErrorIs(t, err, fs.ErrorPermissionDenied)
	_ = h.Close()
	f.hook = nil
	assert.Equal(t, "0123456789", mustRead(t, v, "f"))
}

// An uploaded file whose directory entry has no object is not one that was
// deleted on the remote.
func TestUploadedFileWithoutObject(t *testing.T) {
	ctx := context.Background()
	for _, flags := range []int{os.O_RDONLY, os.O_WRONLY | os.O_APPEND, os.O_WRONLY | os.O_APPEND | os.O_CREATE, os.O_RDWR} {
		t.Run(decodeOpenFlags(flags), func(t *testing.T) {
			r, f, v := newHookVFS(t)
			mustWrite(t, v, "f", os.O_WRONLY|os.O_CREATE, "0123456789")
			uploadNow(t, v)
			node, err := v.Stat("f")
			require.NoError(t, err)
			file := node.(*File)
			forgetObject := func() {
				file.mu.Lock()
				file.o = nil
				file.mu.Unlock()
			}
			forgetObject()
			away := errors.New("server is away")
			f.hook = func(ctx context.Context, op, remote string) error {
				if op == "lookup" {
					return away
				}
				return nil
			}
			_, err = v.OpenFile("f", flags, 0666)
			assert.ErrorIs(t, err, away)
			f.hook = nil
			h, err := v.OpenFile("f", flags, 0666)
			require.NoError(t, err)
			want := "0123456789"
			if flags != os.O_RDONLY {
				_, err = h.WriteString("END")
				require.NoError(t, err)
				if flags&os.O_APPEND != 0 {
					want += "END"
				} else {
					want = "END3456789"
				}
			}
			require.NoError(t, h.Close())
			assert.Equal(t, want, mustRead(t, v, "f"))
			uploadNow(t, v)
			assert.Equal(t, want, getRemote(t, r, "f"))

			if flags == os.O_RDONLY {
				forgetObject()
				o, err := r.Fremote.NewObject(ctx, "f")
				require.NoError(t, err)
				require.NoError(t, o.Remove(ctx))
				_, err = v.OpenFile("f", flags, 0)
				assert.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
}

// The cached version of a file does not become that of a newer one on the
// remote when that is renamed.
func TestRenameOfFileChangedOnRemote(t *testing.T) {
	ctx := context.Background()
	for _, fast := range []bool{false, true} {
		for _, op := range []string{"rename", "modtime"} {
			t.Run(fmt.Sprintf("%s, fast %v", op, fast), func(t *testing.T) {
				r, _, v := newHookVFS(t)
				v = restartVFS(t, v, func(opt *vfscommon.Options) { opt.FastFingerprint = fast })
				putRemote(t, r, "f", "old contents")
				assert.Equal(t, "old contents", mustRead(t, v, "f"))
				r.WriteObject(ctx, "f", "new contents", time.Now().Add(-time.Minute))
				v.FlushDirCache()
				name := "f"
				if op == "rename" {
					name = "g"
					require.NoError(t, v.Rename("f", name))
				} else {
					require.NoError(t, v.Chtimes(name, time.Now(), time.Now()))
				}
				assert.Equal(t, "new contents", mustRead(t, v, name))
			})
		}
	}
}

// rclone 1.76.1 saves the metadata of a file that is written again when it is cut,
// and then only when it is closed. A kill in between leaves the size after the cut,
// so nothing after that is from the file on the remote. A file which is longer was
// cut off while it was written, and stays in the cache.
func TestKilledWhileRewriting(t *testing.T) {
	for _, tt := range []struct {
		name, data string
		saved      int64
		want       string
		held       bool
	}{
		{name: "cut to nothing", data: "short", want: "short", held: true},
		{name: "longer than before", data: "longer contents", want: "longer contents", held: true},
		{name: "cut to a part", data: "\x00\x00\x00ABC", saved: 3, want: "012ABC", held: true},
		{name: "changed inside", data: "\x00\x00\x00ABC\x00\x00\x00\x00", saved: 10, want: "0123456789"}, // it does not say what was written
	} {
		t.Run(tt.name, func(t *testing.T) {
			r, _, v := newHookVFS(t)
			putRemote(t, r, "f", "0123456789")
			mustRead(t, v, "f")
			v.Shutdown()
			data, meta := cachePaths(t, "f")
			opened := time.Now().Add(-time.Minute)
			editCached(t, "f", []byte(tt.data), func(info *vfscache.Info) {
				// all that 1.76.1 saves
				*info = vfscache.Info{ModTime: opened, ATime: opened, Size: tt.saved, Fingerprint: info.Fingerprint, Dirty: true}
			})
			saved, err := os.ReadFile(meta)
			require.NoError(t, err)
			var fields map[string]any
			require.NoError(t, json.Unmarshal(saved, &fields))
			require.ElementsMatch(t, []string{"ModTime", "ATime", "Size", "Rs", "Fingerprint", "Dirty"}, slices.Collect(maps.Keys(fields)))

			for range 2 {
				v = restartVFS(t, v)
				assert.Equal(t, tt.want, mustRead(t, v, "f"))
				uploadNow(t, v)
				if !tt.held {
					assert.Equal(t, tt.want, getRemote(t, r, "f"))
					continue
				}
				assert.Equal(t, "0123456789", getRemote(t, r, "f"))
				kept, err := os.ReadFile(data)
				require.NoError(t, err)
				assert.Equal(t, tt.want, string(kept))
				saved, err := os.ReadFile(meta)
				require.NoError(t, err)
				assert.Regexp(t, `"(CutOff|Unclosed)":\s*true`, string(saved))
			}
		})
	}
}

// Data that is only in the cache stays, whatever its metadata and the remote say.
func TestUnsentDataIsNotUnproven(t *testing.T) {
	const old, changed = "0123456789", "changed here"
	for _, tt := range []struct {
		name     string
		contents string // of the changed file
		isNew    bool   // the remote has no such file
		unknown  bool   // the metadata has no ranges, as after a kill
	}{
		{name: "new file", contents: changed, isNew: true},
		{name: "new file, no ranges", contents: changed, isNew: true, unknown: true},
		{name: "new empty file", isNew: true},
		{name: "changed file", contents: changed},
		{name: "emptied file"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r, f, v := newHookVFS(t)
			if !tt.isNew {
				putRemote(t, r, "f", old)
				mustRead(t, v, "f")
			}
			mustWrite(t, v, "f", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, tt.contents)
			v.Shutdown()
			editCached(t, "f", []byte(tt.contents), func(info *vfscache.Info) {
				require.True(t, info.Dirty)
				info.SourceEnd, info.Run = nil, "" // 1.76.1 has none
				if tt.unknown {
					info.Rs, info.Size = nil, 0
				}
			})

			f.hook = func(ctx context.Context, op, remote string) error { return errors.New("server is away") }
			v = restartVFS(t, v)
			f.hook = nil
			assert.Equal(t, tt.contents, mustRead(t, v, "f"))
			require.NoError(t, v.Rename("f", "g"))
			assert.Equal(t, tt.contents, mustRead(t, v, "g"))
			uploadNow(t, v)
			assert.Equal(t, tt.contents, getRemote(t, r, "g"))
			assert.Equal(t, tt.contents, mustRead(t, restartVFS(t, v), "g"))
		})
	}
}

// A file that is empty on the remote is empty here too.
func TestEmptyFileWithoutFingerprint(t *testing.T) {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "f", "")
	assert.Empty(t, mustRead(t, v, "f"))
	v.Shutdown()
	editCached(t, "f", nil, func(info *vfscache.Info) { info.Fingerprint = "" })
	v = restartVFS(t, v)
	assert.Empty(t, mustRead(t, v, "f"))
	mustWrite(t, v, "f", os.O_WRONLY|os.O_APPEND, "END")
	uploadNow(t, v)
	assert.Equal(t, "END", getRemote(t, r, "f"))
}
