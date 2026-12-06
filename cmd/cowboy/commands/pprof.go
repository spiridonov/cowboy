package commands

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/spf13/cobra"
)

// addPprofFlag registers --pprof-listen-addr, on the commands that run a process worth profiling (node, gateway, single-node).
func addPprofFlag(cmd *cobra.Command, addr *string) {
	cmd.PersistentFlags().StringVar(addr, "pprof-listen-addr", "", "Serve the Go profiler (/debug/pprof/) on this address, for example :6060; empty, the default, serves nothing. "+
		"A profile shows what a process spends its CPU and memory on, which the metrics do not; it also shows the process's internals, so keep the port inside the cluster")
}

// startPprof serves the Go profiler on addr, on a server of its own: the metrics server has a mux that handlers cannot be added to, and
// the profiler should not be on the port of the API. An empty addr starts nothing. The function it returns stops the server.
func startPprof(addr string, logger *slog.Logger) (stop func()) {
	if addr == "" {
		return func() {}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index) // the named profiles too: heap, goroutine, allocs, block, mutex, threadcreate
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	// no write timeout: a CPU profile is written when it ends, 30 seconds by default
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("the profiler's server stopped", "address", addr, "error", err)
		}
	}()
	logger.Info("serving the Go profiler", "address", addr)
	return func() { _ = srv.Shutdown(context.Background()) }
}
