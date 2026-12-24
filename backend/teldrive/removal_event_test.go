package teldrive

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rclone/rclone/backend/teldrive/api"
)

// The scope names the entry only if its removal is all that the event reports.
func TestRemovalEventNamesEntry(t *testing.T) {
	leaf, moved := b3Location(b3Left, "leaf"), b3Location(b3Right, "leaf")
	for _, tc := range []struct {
		name, event, kind, before, after string
		want                             string
	}{
		{"file", "file.trashed", "file", leaf, leaf, "left/leaf"},
		{"folder", "file.trashed", "folder", leaf, leaf, "left/leaf"},
		{"moved too", "file.trashed", "file", leaf, moved, ""},
		{"renamed too", "file.trashed", "file", leaf, b3Location(b3Left, "other"), ""},
		{"parent unknown", "file.trashed", "file", b3Location(b3Child, "leaf"), b3Location(b3Child, "leaf"), ""},
		{"place invalid", "file.trashed", "file", leaf, `{"name":""}`, ""},
		{"kind unknown", "file.trashed", "", leaf, leaf, ""},
		{"purged", "file.purged", "file", leaf, "", ""},
		{"updated", "file.updated", "file", leaf, leaf, ""},
		{"restored", "file.restored", "file", leaf, leaf, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, f := newFolderServer(t, "")
			f.dirCache.Put("left", b3Left)
			f.dirCache.Put("right", b3Right)
			event := api.EventEnvelope{ResourceID: b3Resource, Before: json.RawMessage(tc.before)}
			if tc.after != "" {
				event.After = json.RawMessage(tc.after)
			}
			event.Payload.Kind = tc.kind
			scope := f.orderedEventChange(tc.event, event).scope
			require.Equal(t, tc.want, scope.RemovedPath)
			if tc.want == "" {
				require.Empty(t, scope.RemovedID)
				return
			}
			require.Equal(t, b3Resource, scope.RemovedID)
			require.Equal(t, []string{"left"}, scope.Parents)
			require.Equal(t, tc.kind == "folder", len(scope.Subtrees) == 1)
			require.False(t, scope.All)
		})
	}
}
