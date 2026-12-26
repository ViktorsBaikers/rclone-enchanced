package teldrive

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The object of a move knows its new name and folder.
func TestMoveResultNameAndParent(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "src/a", "dst/")
	f := s.remote(ctx, "")
	src, err := f.NewObject(ctx, "src/a")
	require.NoError(t, err)
	moved, err := f.Move(ctx, src, "dst/b")
	require.NoError(t, err)
	found, err := f.NewObject(ctx, "dst/b")
	require.NoError(t, err)
	assert.Equal(t, found.(*Object).ParentID(), moved.(*Object).ParentID())
	assert.Equal(t, found.(*Object).name, moved.(*Object).name)
}

// Open reads one version of an object while an upload replaces it.
func TestOpenDuringReplace(t *testing.T) {
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		if r.URL.Path != "/api/v1/files/id-"+name+"/content/"+name {
			t.Errorf("mixed versions: %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, name)
	})
	version := func(name string) *Object {
		return &Object{fs: o.fs, remote: "file", id: "id-" + name, name: name, size: int64(len(name))}
	}
	o.assign(version("a"))
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				o.assign(version("bb"))
				o.assign(version("a"))
			}
		}
	}()
	for range 200 {
		in, err := o.Open(context.Background())
		if assert.NoError(t, err) {
			_ = in.Close()
		}
	}
	close(stop)
	<-stopped
}

// A changed size without a hash is reported with both sizes.
func TestOpenChangedSizeNamesSizes(t *testing.T) {
	o := newUploadTestObject(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "12345") })
	o.assign(&Object{fs: o.fs, remote: "file", id: "id", name: "file", size: 3})
	_, err := o.Open(context.Background())
	require.ErrorIs(t, err, errContentChanged)
	require.ErrorContains(t, err, "5 bytes, expected 3")
}
