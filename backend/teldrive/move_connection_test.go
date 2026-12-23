package teldrive

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every request reuses the connection of the one before.
func TestMoveReusesConnection(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "src/a", "dst/")
	var opened atomic.Int32
	server := httptest.NewUnstartedServer(s)
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	s.url = server.URL
	f := s.remote(ctx, "")
	src, err := f.NewObject(ctx, "src/a")
	require.NoError(t, err)
	opened.Store(0)
	names := []string{"dst/a", "src/a"}
	for i := range 20 {
		src, err = f.Move(ctx, src, names[i%2])
		require.NoError(t, err)
	}
	assert.LessOrEqual(t, opened.Load(), int32(2), "connections for 20 moves")
}
