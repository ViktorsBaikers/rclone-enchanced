package teldrive

import (
	"path"
	"strconv"
	"strings"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	fssync "github.com/rclone/rclone/fs/sync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// src/a moves to dst/b while src/b and dst/a exist. An unknown step leaves the
// file under its old or its new name, and never changes the other files.
func TestMoveBothNamesTaken(t *testing.T) {
	before := []string{"src/a", "src/b", "dst/a"}
	after := []string{"dst/b", "src/b", "dst/a"}
	for _, tc := range []struct {
		name    string
		outcome moveOutcome
		changes string // change requests with this outcome; request 1 meets src/b
		want    []string
		ok      bool
	}{
		{"works", moveWorks, "", after, true},
		{"each answer lost once", moveLost, "246", after, true},
		{"temporary name lost", moveLost, "23", before, false},
		{"temporary name failed", moveFailed, "23", before, false},
		{"move lost", moveLost, "34", before, false},
		{"move failed", moveFailed, "34", before, false},
		{"rename lost", moveLost, "45", after, false},
		{"rename failed", moveFailed, "45", before, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, before...)
			f := s.remote(ctx, "")
			src, err := f.NewObject(ctx, "src/a")
			require.NoError(t, err)
			s.setOutcome(func(change int) moveOutcome {
				if strings.Contains(tc.changes, strconv.Itoa(change)) {
					return tc.outcome
				}
				return moveWorks
			})
			_, err = f.Move(ctx, src, "dst/b")
			assert.Equal(t, tc.ok, err == nil, "%v", err)
			s.requireFiles(tc.want...)
		})
	}
}

// The old name is free in the other folder, and taken when the move arrives.
func TestMoveNameTakenMeanwhile(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "src/a", "dst/other")
	f := s.remote(ctx, "")
	src, err := f.NewObject(ctx, "src/a")
	require.NoError(t, err)
	s.setOutcome(func(change int) moveOutcome {
		if change == 1 {
			s.add("dst/a")
		}
		return moveWorks
	})
	_, err = f.Move(ctx, src, "dst/b")
	require.NoError(t, err)
	s.requireFiles("dst/b", "dst/a", "dst/other")
}

// When the rollback fails as well, the error says under which name the file
// is, and for a folder the next attempt goes on from there.
func TestMoveBothNamesTakenRollbackLost(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "src/a", "src/b", "dst/a")
	f := s.remote(ctx, "")
	src, err := f.NewObject(ctx, "src/a")
	require.NoError(t, err)
	fail := func(change int) moveOutcome {
		if change >= 3 {
			return moveFailed
		}
		return moveWorks
	}
	s.setOutcome(fail)
	_, err = f.Move(ctx, src, "dst/b")
	require.ErrorContains(t, err, tempMoveName(src.(*Object).id))
	s.requireFiles("src/"+tempMoveName(src.(*Object).id), "src/b", "dst/a")
	s.setOutcome(nil)
	_, err = f.Move(ctx, src, "dst/b")
	require.NoError(t, err)
	s.requireFiles("dst/b", "src/b", "dst/a")

	s = newMoveServer(t, "src/a/one", "src/b/two", "dst/a/three")
	from, to := s.remote(ctx, "src/a"), s.remote(ctx, "dst/b")
	s.setOutcome(fail)
	require.Error(t, fssync.MoveDir(ctx, to, from, false, false))
	s.setOutcome(nil)
	require.NoError(t, fssync.MoveDir(ctx, to, from, false, false))
	s.requireFiles("dst/b/one", "src/b/two", "dst/a/three")
}

// The log says where a file is that was moved halfway, as nothing keeps its
// place free any more.
func TestMoveHalfwayIsLogged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before []string // besides src/a
		fail   int      // the first change request that fails
		left   string
	}{
		{"moved, not renamed", []string{"dst/other"}, 2, "dst/a"},
		{"renamed, not moved", []string{"dst/a"}, 2, "src/b"},
		{"temporary name", []string{"src/b", "dst/a"}, 3, "src/.rclone-move-ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b3CaptureLogs(t)
			ctx := moveContext(t)
			s := newMoveServer(t, append(tc.before, "src/a")...)
			f := s.remote(ctx, "")
			src, err := f.NewObject(ctx, "src/a")
			require.NoError(t, err)
			s.setOutcome(func(change int) moveOutcome {
				if change >= tc.fail {
					return moveFailed
				}
				return moveWorks
			})
			_, err = f.Move(ctx, src, "dst/b")
			require.Error(t, err)
			left := strings.Replace(tc.left, "ID", src.(*Object).id, 1)
			s.requireFiles(append(tc.before, left)...)
			log := strings.ReplaceAll(b3LogSink.String(), `\"`, `"`)
			assert.Contains(t, log, `"a" was only moved halfway, and that could not be undone. It should now be at "`+left+`"`)
		})
	}
}

// A file which was left under its temporary name in either folder is moved by
// the next attempt, whether that looks the source up again or not.
func TestMoveRetryFromTemporaryName(t *testing.T) {
	for _, tc := range []struct {
		left string // folder in which the first attempt leaves it
		from int    // the first request that fails
		next string // destination of the next attempt
	}{
		{"src", 3, "dst/b"},
		{"dst", 4, "dst/b"},
		{"src", 3, "other/a"},
	} {
		for _, lookup := range []bool{false, true} {
			t.Run(tc.left+"_"+path.Dir(tc.next)+"_"+strconv.FormatBool(lookup), func(t *testing.T) {
				ctx := moveContext(t)
				s := newMoveServer(t, "src/a", "src/b", "dst/a")
				f := s.remote(ctx, "")
				src, err := f.NewObject(ctx, "src/a")
				require.NoError(t, err)
				id := src.(*Object).id
				s.setOutcome(func(change int) moveOutcome {
					if change >= tc.from {
						return moveFailed
					}
					return moveWorks
				})
				_, err = f.Move(ctx, src, "dst/b")
				require.Error(t, err)
				s.requireFiles(tc.left+"/"+tempMoveName(id), "src/b", "dst/a")
				s.setOutcome(nil)
				if lookup {
					src, err = f.NewObject(ctx, "src/a")
					require.NoError(t, err)
				}
				_, err = f.Move(ctx, src, tc.next)
				require.NoError(t, err)
				s.requireFiles(tc.next, "src/b", "dst/a")
				_, err = f.NewObject(ctx, "src/a")
				require.ErrorIs(t, err, fs.ErrorObjectNotFound)
			})
		}
	}
}

// An overwriting move, which trashes its destination first, arrives.
func TestMoveOverwriteBothNamesTaken(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "src/a", "src/b", "dst/a", "dst/b")
	f := s.remote(ctx, "")
	src, err := f.NewObject(ctx, "src/a")
	require.NoError(t, err)
	dst, err := f.NewObject(ctx, "dst/b")
	require.NoError(t, err)
	_, err = operations.Move(ctx, f, dst, "dst/b", src)
	require.NoError(t, err)
	moved, err := f.NewObject(ctx, "dst/b")
	require.NoError(t, err)
	assert.Equal(t, src.(*Object).id, moved.(*Object).id)
}
