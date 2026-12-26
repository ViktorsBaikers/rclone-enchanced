package vfs

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/stretchr/testify/require"
)

// slowTimeObject sets its time late: it hands the time to asked and waits for
// the answer.
type slowTimeObject struct {
	fs.Object
	modTime atomic.Pointer[time.Time]
	asked   chan time.Time
	answer  chan error
}

func (o *slowTimeObject) ModTime(ctx context.Context) time.Time {
	if t := o.modTime.Load(); t != nil {
		return *t
	}
	return o.Object.ModTime(ctx)
}

func (o *slowTimeObject) SetModTime(_ context.Context, modTime time.Time) error {
	o.asked <- modTime
	err := <-o.answer
	if err == nil {
		o.modTime.Store(&modTime)
	}
	return err
}

// A slow request to set the time of a file holds up neither its folder nor its
// attributes, and the last time wins.
func TestSlowSetModTimeHoldsUpNobody(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		node, err := v.Stat("p/next/file")
		require.NoError(t, err)
		file := node.(*File)
		o := &slowTimeObject{Object: file.getObject(), asked: make(chan time.Time), answer: make(chan error)}
		file.setObjectNoUpdate(o)
		times := []time.Time{t1.Add(time.Hour), t1.Add(2 * time.Hour), t1.Add(3 * time.Hour)}
		done := make(chan error, len(times))
		go func() { done <- file.SetModTime(times[0]) }()
		require.True(t, (<-o.asked).Equal(times[0]))

		inTime(t, "ls of its folder", func() error { _, err := v.ReadDir("p/next"); return err })
		inTime(t, "forget", func() error { v.root.ForgetAll(); return nil })
		inTime(t, "stat", func() error {
			if !file.ModTime().Equal(times[0]) {
				return errors.New("shows the old time")
			}
			return nil
		})
		for _, modTime := range times[1:] {
			go func() { done <- file.SetModTime(modTime) }()
			require.Eventually(t, func() bool { return file.ModTime().Equal(modTime) }, 5*time.Second, time.Millisecond)
		}
		o.answer <- nil
		require.True(t, (<-o.asked).Equal(times[2]), "the last one, and one request for both")
		o.answer <- nil
		for range times {
			require.NoError(t, <-done)
		}
		require.True(t, file.ModTime().Equal(times[2]))
		require.True(t, o.ModTime(t.Context()).Equal(times[2]))

		// An error is reported, and the file shows the time it has.
		go func() { done <- file.SetModTime(t1) }()
		<-o.asked
		o.answer <- errors.New("refused")
		require.ErrorContains(t, <-done, "refused")
		require.True(t, file.ModTime().Equal(times[2]))

		// The file goes away meanwhile.
		go func() { done <- file.SetModTime(t1) }()
		<-o.asked
		inTime(t, "remove", file.Remove)
		o.answer <- errors.New("not found")
		require.NoError(t, <-done)
	})
}

// A listing which the server answered before a file got its time does not bring
// the old time back.
func TestSetModTimeDuringListing(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		require.Equal(t, []string{"old"}, slowNames(t, v))
		slow := v.root.cachedDir("p/slow")
		node, err := slow.Stat("old")
		require.NoError(t, err)
		file := node.(*File)
		older := file.getObject()
		o := &slowTimeObject{Object: older, asked: make(chan time.Time, 1), answer: make(chan error, 1)}
		o.answer <- nil
		file.setObjectNoUpdate(o)

		slow.invalidateDir("p/slow")
		taken := make(chan chan struct{}, 20)
		f.taken.Store(&taken)
		reader := make(chan []string, 1)
		go func() { reader <- slowNames(t, v) }()
		release := <-taken
		f.taken.Store(nil)
		want := t1.Add(time.Hour)
		inTime(t, "set the time", func() error { return file.SetModTime(want) })
		close(release)
		require.Equal(t, []string{"old"}, <-reader)
		require.True(t, file.ModTime().Equal(want), "shows the old time")
	})
}

// The entry of a folder is read while a listing of its parent replaces it.
func TestDirEntryDuringListing(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		require.Equal(t, []string{"old"}, slowNames(t, v))
		dir := v.root.cachedDir("p/slow")
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 200 {
				_ = dir.DirEntry().Remote()
			}
		}()
		for range 20 {
			v.root.cachedDir("p").invalidateDir("p")
			_, err := v.ReadDir("p")
			require.NoError(t, err)
		}
		<-done
	})
}

// The upload takes the time from the cache. One that was set before the last write is
// not set at the end, which cancelled the upload that was done and queued it again.
func TestSetModTimeBeforeWriteAndUpload(t *testing.T) {
	r, _, v := newHookVFS(t)
	writeString(t, v, "f", "old")
	node, err := v.Stat("f")
	require.NoError(t, err)
	require.NoError(t, node.SetModTime(t1))
	h, err := node.Open(os.O_WRONLY | os.O_TRUNC)
	require.NoError(t, err)
	_, err = h.Write([]byte("new"))
	require.NoError(t, err)
	require.NoError(t, h.Close())
	uploadNow(t, v)
	o, err := r.Fremote.NewObject(t.Context(), "f")
	require.NoError(t, err)
	require.False(t, o.ModTime(t.Context()).Equal(t1))
	require.True(t, node.ModTime().Equal(o.ModTime(t.Context())))
	require.NoError(t, node.SetModTime(t1))
	o, err = r.Fremote.NewObject(t.Context(), "f")
	require.NoError(t, err)
	require.True(t, o.ModTime(t.Context()).Equal(t1))
}
