package commands

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/evrblk/monstera"
	monstera_grpc "github.com/evrblk/monstera/transport/grpc"
	"github.com/evrblk/yellowstone-common/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"github.com/spiridonov/cowboy/pkg/cowboy"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/server/loki"
)

var gatewayCmdCfg struct {
	httpListenAddr       string
	prometheusListenAddr string
	pprofListenAddr      string
	nodes                monsteraNodesFlags
	zone                 string
	system               systemFlags
	log                  logFlags
}

// The gateway runs the Distributor, the Querier and the collectors. The Ingester workers, which hold the
// replica-local state that the Querier reads, run on the nodes, next to their cores. The gateway and the nodes share the
// object store (a directory, --object-dir).
var gatewayCmd = &cobra.Command{
	Use:   "gateway",
	Short: "Run Cowboy API Gateway",
	Run: func(cmd *cobra.Command, args []string) {
		baseLogger := setupLogger(gatewayCmdCfg.log).With("service_name", "gateway")
		baseLogger.Info("Initializing Cowboy API Gateway Server")
		sf := &gatewayCmdCfg.system
		if err := sf.validate(); err != nil {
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
		metricsSrv := metrics.NewMetricsServer(gatewayCmdCfg.prometheusListenAddr)
		metricsSrv.Start()
		stopPprof := startPprof(gatewayCmdCfg.pprofListenAddr, baseLogger)

		// Node discovery + polling config provider: the gateway learns the cluster
		// config from the cluster itself and refreshes as the topology changes.
		discovery, err := buildNodeDiscovery(gatewayCmdCfg.nodes)
		if err != nil {
			baseLogger.Error(err.Error())
			os.Exit(1)
		}
		adminClient := monstera_grpc.NewAdminClient()
		provider := monstera.NewPollingClusterConfigProvider(discovery, adminClient, monstera.PollingOptions{})

		// Data plane + Monstera client
		transport := monstera_grpc.NewDataPlaneClient()
		monsteraClient := monstera.NewMonsteraClient(provider, transport, clientConfig(gatewayCmdCfg.zone))

		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if err := monsteraClient.Start(ctx); err != nil {
			baseLogger.Error("failed to start monstera client", "error", err)
			os.Exit(1)
		}

		cfg, err := sf.config()
		if err != nil {
			baseLogger.Error("invalid flags", "error", err)
			os.Exit(1)
		}
		cfg.Logger = baseLogger.With("component", "worker")
		sys, err := cowboy.NewGateway(cfg, monsteraClient)
		if err != nil {
			baseLogger.Error("failed to start", "error", err)
			os.Exit(1)
		}
		if err := sys.Start(ctx); err != nil {
			baseLogger.Error("failed to start collectors", "error", err)
			os.Exit(1)
		}

		srv := &http.Server{Addr: gatewayCmdCfg.httpListenAddr, Handler: sys.Handler, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			<-ctx.Done()
			baseLogger.Info("Received SIGINT. Shutting down")
			shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = srv.Shutdown(shutdown)
		}()

		baseLogger.Info("Starting API Gateway Server", "address", gatewayCmdCfg.httpListenAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			baseLogger.Error("server failed", "error", err)
		}
		sys.Stop()
		monsteraClient.Stop()
		adminClient.Close()
		metricsSrv.Stop()
		stopPprof()
		baseLogger.Info("Exiting")
	},
}

func init() {
	runCmd.AddCommand(gatewayCmd)

	gatewayCmd.PersistentFlags().StringVarP(&gatewayCmdCfg.httpListenAddr, "http-listen-addr", "", ":3100", "HTTP API bind address")
	addPprofFlag(gatewayCmd, &gatewayCmdCfg.pprofListenAddr)
	gatewayCmd.PersistentFlags().StringVarP(&gatewayCmdCfg.prometheusListenAddr, "prometheus-listen-addr", "", ":2112", "Prometheus metrics bind address")

	addMonsteraNodesFlags(gatewayCmd, &gatewayCmdCfg.nodes)
	addZoneFlag(gatewayCmd, &gatewayCmdCfg.zone)
	addSystemFlags(gatewayCmd, &gatewayCmdCfg.system)
	addBucketBitsFlag(gatewayCmd, &gatewayCmdCfg.system)
	addFlushMaxAgeFlag(gatewayCmd, &gatewayCmdCfg.system)
	addCollectorFlags(gatewayCmd, &gatewayCmdCfg.system)
	addLogFlags(gatewayCmd, &gatewayCmdCfg.log)
}
