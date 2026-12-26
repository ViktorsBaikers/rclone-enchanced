//go:build unix

package log

import (
	"log/slog"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
)

func TestSystemdMessage(t *testing.T) {
	assert.Equal(t, "NOTICE: text", systemdMessage(fs.SlogLevelNotice, "text")) // not INFO+2
	assert.Equal(t, "INFO  : text", systemdMessage(slog.LevelInfo, "text"))
}
