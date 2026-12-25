package teldrive

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
)

// A change outside the mounted folder is ignored if the mount knows that it is
// outside, and one whose place it does not know makes everything stale.
func TestEventOutsideMount(t *testing.T) {
	const (
		inner   = "88888888-8888-4888-8888-888888888888"
		fresh   = "99999999-9999-4999-8999-999999999999"
		foreign = b3Right
		late    = b3Child
	)
	all, none := fs.ChangeScope{All: true}, fs.ChangeScope{}
	in := func(parent, folder string) fs.ChangeScope {
		scope := fs.ChangeScope{Parents: []string{parent}}
		if folder != "" {
			scope.Subtrees = []string{folder}
		}
		return scope
	}
	type step struct {
		name, event, id, kind string
		before, after         string
		want                  fs.ChangeScope
	}
	file := func(name, parent string, want fs.ChangeScope) step {
		return step{name, "file.created", b3Resource, "file", "", b3Location(parent, "film"), want}
	}
	for _, tc := range []struct {
		name, root string
		listed     bool
		steps      []step
	}{
		{"not listed", "top/mount", false, []step{
			file("beside the mount", b3Left, none),
			file("in the account root", "", none),
			file("in the mount", b3Mount, in("", "")),
			file("unknown", foreign, all),
		}},
		{"listed", "top/mount", true, []step{
			file("elsewhere", foreign, none),
			file("in a folder of the mount", inner, in("inner", "")),
			{"new folder elsewhere", "file.created", late, "folder", "", b3Location(foreign, "late"), none},
			{"new folder", "file.created", fresh, "folder", "", b3Location(inner, "new"), in("inner", "inner/new")},
			file("in the new folder", fresh, in("inner/new", "")),
			file("still elsewhere", foreign, none),
		}},
		{"folder moves in", "top/mount", true, []step{
			{"move", "file.updated", b3Resource, "folder", b3Location(foreign, "x"), b3Location(inner, "x"), in("inner", "inner/x")},
			file("maybe below the moved one", late, all),
		}},
		{"folder comes back from the trash", "top/mount", true, []step{
			{"restore", "file.restored", b3Resource, "folder", b3Location(inner, "x"), b3Location(inner, "x"), in("inner", "inner/x")},
			file("maybe below it", late, all),
		}},
		{"folder leaves", "top/mount", true, []step{
			{"move", "file.updated", inner, "folder", b3Location(b3Mount, "inner"), b3Location(foreign, "inner"), in("", "inner")},
			file("in it", inner, all),
		}},
		{"content before its folder", "top/mount", true, []step{
			{"content", "file.created", late, "folder", "", b3Location(b3Resource, "late"), none},
			{"folder", "file.created", b3Resource, "folder", "", b3Location(inner, "new"), all},
		}},
		{"mount of the root", "", true, []step{file("unknown", foreign, all)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := b3StreamFixture(t, tc.root, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Query().Get("parentId") {
				case "":
					b3Folder(w, b3Left, "", "top")
				case b3Left:
					b3Folder(w, b3Mount, b3Left, "mount")
				default:
					b3Folder(w, inner, b3Mount, "inner")
				}
			})
			require.NoError(t, f.dirCache.FindRoot(t.Context(), false))
			if tc.listed {
				require.NoError(t, f.ListR(t.Context(), "", func(fs.DirEntries) error { return nil }))
			}
			for _, s := range tc.steps {
				event := api.EventEnvelope{ResourceID: s.id, After: json.RawMessage(s.after)}
				if s.before != "" {
					event.Before = json.RawMessage(s.before)
				}
				event.Payload.Kind, event.Payload.Status = s.kind, "active"
				scope := f.orderedEventChange(s.event, event).scope
				if s.want.All {
					require.True(t, scope.All, s.name)
				} else {
					require.Equal(t, s.want, scope, s.name)
				}
			}
		})
	}
}
