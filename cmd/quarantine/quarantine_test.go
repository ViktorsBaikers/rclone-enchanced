package quarantine

import (
	"strings"
	"testing"
)

func TestQuarantineRejectsInvalidPublication(t *testing.T) {
	previousRoot, previousTarget, previousPublication := cacheRoot, target, publication
	t.Cleanup(func() {
		cacheRoot, target, publication = previousRoot, previousTarget, previousPublication
	})
	cacheRoot = "/tmp/cache"
	target = "/tmp/target"
	publication = "unknown"
	err := commandDefinition.RunE(commandDefinition, nil)
	if err == nil || !strings.Contains(err.Error(), "publication must be") {
		t.Fatalf("RunE() error = %v, want publication validation error", err)
	}
}
