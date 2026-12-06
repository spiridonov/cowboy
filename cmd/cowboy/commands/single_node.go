package commands

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/evrblk/yellowstone-common/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"github.com/spiridonov/cowboy/pkg/cowboy"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/server/loki"
)

var singleNodeCmdCfg struct {
	httpListenAddr       string
	prometheusListenAddr string
	pprofListenAddr      string
	system               systemFlags
	log                  logFlags
}

var singleNodeCmd = &cobra.Command{
	Use:   "single-node",
	Short: "Run Cowboy in single-node mode",
	Run: func(cmd *cobra.Command, args []string) {
		baseLogger := setupLogger(singleNodeCmdCfg.log).With("service_name", "single-node")
		baseLogger.Info("Initializing Cowboy")
		sf := &singleNodeCmdCfg.system
		if err := errors.Join(sf.validate(), sf.validateStagingShards()); err != nil {
			baseLogger.Error("invalid flags", "error", err)
			os.Exit(1)
		}
		if sf.narrowBuckets() {
			baseLogger.Warn("there are more Ingester shards than key buckets: a shard reads whole frames of the objects (raise --bucket-bits)",
				"ingester_shards", sf.ingesterShards, "buckets", 1<<sf.bucketBits)
		}

		// Metrics
		loki.RegisterMetrics(prometheus.DefaultRegisterer)
		distributor.RegisterMetrics(prometheus.DefaultRegisterer)
		metricsSrv := metrics.NewMetricsServer(singleNodeCmdCfg.prometheusListenAddr)
		metricsSrv.Start()
		stopPprof := startPprof(singleNodeCmdCfg.pprofListenAddr, baseLogger)

		cfg, err := sf.config()
		if err != nil {
			baseLogger.Error("invalid flags", "error", err)
			os.Exit(1)
		}
		cfg.Logger = baseLogger.With("component", "worker")
		sys, err := cowboy.NewNonclustered(cfg)
		if err != nil {
			baseLogger.Error("failed to start", "error", err)
			os.Exit(1)
		}

		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if err := sys.Start(ctx); err != nil {
			baseLogger.Error("failed to start workers", "error", err)
			os.Exit(1)
		}

		srv := &http.Server{Addr: singleNodeCmdCfg.httpListenAddr, Handler: sys.Handler, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			<-ctx.Done()
			baseLogger.Info("Received SIGINT. Shutting down")
			shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = srv.Shutdown(shutdown)
		}()

		baseLogger.Info("Starting API Gateway Server", "address", singleNodeCmdCfg.httpListenAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			baseLogger.Error("server failed", "error", err)
		}
		sys.Stop()
		metricsSrv.Stop()
		stopPprof()
		baseLogger.Info("Exiting")
	},
}

func init() {
	runCmd.AddCommand(singleNodeCmd)

	singleNodeCmd.PersistentFlags().StringVarP(&singleNodeCmdCfg.httpListenAddr, "http-listen-addr", "", ":3100", "HTTP API bind address")
	addPprofFlag(singleNodeCmd, &singleNodeCmdCfg.pprofListenAddr)
	singleNodeCmd.PersistentFlags().StringVarP(&singleNodeCmdCfg.prometheusListenAddr, "prometheus-listen-addr", "", ":2112", "Prometheus metrics bind address")

	addSystemFlags(singleNodeCmd, &singleNodeCmdCfg.system)
	addStagingShardsFlag(singleNodeCmd, &singleNodeCmdCfg.system)
	addIdServiceShardsFlag(singleNodeCmd, &singleNodeCmdCfg.system)
	addBucketBitsFlag(singleNodeCmd, &singleNodeCmdCfg.system)
	addWorkerFlags(singleNodeCmd, &singleNodeCmdCfg.system)
	addCollectorFlags(singleNodeCmd, &singleNodeCmdCfg.system)
	addLogFlags(singleNodeCmd, &singleNodeCmdCfg.log)
}
