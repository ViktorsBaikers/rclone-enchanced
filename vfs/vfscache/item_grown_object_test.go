package vfscache

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Another open finds a longer version on the remote. A read over the old end
// gets its bytes, not zeros.
func TestItemReadOverTheEndOfAReplacedFile(t *testing.T) {
	r, c := newItemTestCache(t)
	ctx := context.Background()
	r.WriteObject(ctx, "file.bin", "contents", time.Now())
	o, err := c.fremote.NewObject(ctx, "file.bin")
	require.NoError(t, err)
	item, _ := c.get("file.bin")
	require.NoError(t, item.Open(o))
	buf := make([]byte, 100)
	n, _ := item.ReadAt(buf, 0)
	assert.Equal(t, "contents", string(buf[:n]))
	r.WriteObject(ctx, "file.bin", "CONTENTS and more", time.Now().Add(time.Hour))
	o, err = c.fremote.NewObject(ctx, "file.bin")
	require.NoError(t, err)
	require.NoError(t, item.Open(o))
	n, _ = item.ReadAt(buf, 0)
	assert.Equal(t, "CONTENTS and more", string(buf[:n]))
	require.NoError(t, item.Close(nil))
	require.NoError(t, item.Close(nil))
}
