package commands

import (
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The profiler serves the profiles on the address it is given, and nothing with an empty one.
func TestStartPprof(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	startPprof("", logger)() // starts nothing, and stopping it is a no-op

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	stop := startPprof(addr, logger)
	defer stop()
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + addr + "/debug/pprof/goroutine?debug=1")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode == http.StatusOK && len(body) > 0
	}, 5*time.Second, 50*time.Millisecond)
}
