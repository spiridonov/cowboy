// Command debug-cluster runs a Cowboy cluster (Monstera nodes and, optionally, the HTTP
// gateway) in one process, for local debugging.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"sync"
	"syscall"
	"time"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/transport"
	"github.com/evrblk/monstera/transport/grpc"
	"github.com/evrblk/monstera/transport/local"
	"github.com/evrblk/yellowstone-common/metrics"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/cowboy"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/server/loki"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

var (
	configPath           = flag.String("config", "./cluster_config.json", "Path to cluster config file")
	baseDataDir          = flag.String("data-dir", "./.data", "Base directory for node data")
	prometheusListenAddr = flag.String("prometheus-listen-addr", ":2112", "Prometheus metrics bind address")
	cpuProfile           = flag.String("cpu-profile", "", "Write CPU profile to file")
	transportType        = flag.String("transport", "grpc", "Transport type: 'grpc' or 'local'")
	gatewayPort          = flag.Int("gateway-port", 0, "HTTP gateway port for client connections (0 = disabled)")
	ingesterShards       = flag.Int("ingester-shards", 4, "Number of Ingester shards; must match the cluster config")
	indexerShards        = flag.Int("indexer-shards", 2, "Number of Indexer shards; must match the cluster config")
	bucketBits           = flag.Int("bucket-bits", sharding.DefaultKeyBucketBits, "Key bucket bits of the staging objects the gateway's Distributor writes (6 to 16); the StagingService shards come from the cluster config")
)

type nodeRunner struct {
	nodeID         string
	dataDir        string
	clusterConfig  *cluster.Config
	monsteraNode   *monstera.Node
	monsteraServer *grpc.GrpcServer
	store          *nodestore.Store
}

func newNodeRunner(nodeID string, baseDataDir string, clusterConfig *cluster.Config) (*nodeRunner, error) {
	dataDir := filepath.Join(baseDataDir, nodeID)
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory for %s: %w", nodeID, err)
	}

	// Shared Badger store for the application cores, with a node-local registry handing
	// out a stable prefix per replica
	store, err := nodestore.Open(filepath.Join(dataDir, "cores"))
	if err != nil {
		return nil, fmt.Errorf("failed to create data store for %s: %w", nodeID, err)
	}

	return &nodeRunner{nodeID: nodeID, dataDir: dataDir, clusterConfig: clusterConfig, store: store}, nil
}

func (nr *nodeRunner) start(transport transport.DataPlane, useGrpc bool, cfg cowboy.Config) error {
	log.Printf("Starting node %s...", nr.nodeID)

	node, err := nr.clusterConfig.GetNode(nr.nodeID)
	if err != nil {
		return fmt.Errorf("failed to get node config for %s: %w", nr.nodeID, err)
	}

	monsteraNodeConfig := monstera.DefaultMonsteraNodeConfig
	monsteraNodeConfig.RaftStore = monstera.RaftStoreInMemory

	monsteraNode, err := monstera.NewNode(nr.dataDir, cfg.ApplicationDescriptors(nr.store), monsteraNodeConfig, transport)
	if err != nil {
		return fmt.Errorf("failed to create Monstera node %s: %w", nr.nodeID, err)
	}

	nr.monsteraNode = monsteraNode

	// Starting Monstera node. A fresh data dir comes up UNPROVISIONED; bootstrap it
	// in-process with the cluster config (mirrors an admin Bootstrap over the wire).
	monsteraNode.Start()
	if monsteraNode.NodeState() == monstera.NodeStateUnprovisioned {
		if err := monsteraNode.Bootstrap(context.Background(), nr.nodeID, nr.clusterConfig); err != nil {
			return fmt.Errorf("failed to bootstrap Monstera node %s: %w", nr.nodeID, err)
		}
	}

	// Only start gRPC server when using gRPC transport
	if useGrpc {
		nr.monsteraServer = grpc.NewGrpcServer(monsteraNode)

		go func() {
			log.Printf("Starting gRPC server for %s on %s", nr.nodeID, node.GrpcAddress)
			err := nr.monsteraServer.Serve(node.GrpcAddress)
			if err != nil {
				log.Printf("Monstera server for %s stopped: %v", nr.nodeID, err)
			} else {
				log.Printf("Monstera server for %s stopped", nr.nodeID)
			}
		}()
	}

	return nil
}

func (nr *nodeRunner) stop() {
	log.Printf("Stopping node %s...", nr.nodeID)
	if nr.monsteraNode != nil {
		nr.monsteraNode.Stop()
	}
	if nr.monsteraServer != nil {
		nr.monsteraServer.Stop()
	}
	if nr.store != nil {
		nr.store.Close()
	}
}

func main() {
	flag.Parse()

	// CPU profiling
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			log.Fatalf("Failed to create CPU profile: %v", err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			log.Fatalf("Failed to start CPU profile: %v", err)
		}
		defer pprof.StopCPUProfile()
		log.Printf("CPU profiling enabled, writing to %s", *cpuProfile)
	}

	log.Println("Initializing Debug Cluster...")

	// Metrics
	monstera.RegisterMetrics(prometheus.DefaultRegisterer)
	coreapis.RegisterMetrics(prometheus.DefaultRegisterer)
	loki.RegisterMetrics(prometheus.DefaultRegisterer)
	metricsSrv := metrics.NewMetricsServer(*prometheusListenAddr)
	metricsSrv.Start()
	defer metricsSrv.Stop()

	// Validate and configure transport
	useGrpc := true
	var nodeTransport transport.DataPlane

	switch *transportType {
	case "grpc":
		log.Println("Using gRPC transport")
	case "local":
		log.Println("Using local in-memory transport")
		useGrpc = false
		nodeTransport = local.NewLocalTransport()
		defer nodeTransport.Close()
	default:
		log.Fatalf("Invalid transport type: %s (must be 'grpc' or 'local')", *transportType)
	}

	// Load monstera cluster config
	clusterConfig, err := cluster.LoadConfigFromFile(*configPath)
	if err != nil {
		log.Fatalf("Failed to load cluster config: %v", err)
	}

	// The nodes, the workers of their Ingester replicas and the gateway share one configuration, and so one object store.
	if !sharding.ValidKeyBucketBits(*bucketBits) {
		log.Fatalf("--bucket-bits must be from %d to %d, got %d", sharding.MinKeyBucketBits, sharding.MaxKeyBucketBits, *bucketBits)
	}
	cfg := cowboy.Config{
		IngesterShards: *ingesterShards, IndexerShards: *indexerShards, DataDir: *baseDataDir, Logger: slog.Default(),
		Distributor: distributor.Config{BucketBits: *bucketBits},
	}
	if err := cfg.Prepare(); err != nil {
		log.Fatalf("Failed to prepare the configuration: %v", err)
	}

	// Create node runners for all nodes in the cluster config
	nodes := clusterConfig.GetNodes()
	log.Printf("Creating runners for %d nodes from cluster config", len(nodes))
	runners := make([]*nodeRunner, 0, len(nodes))

	for _, node := range nodes {
		nodeID := node.GetId()
		runner, err := newNodeRunner(nodeID, *baseDataDir, clusterConfig)
		if err != nil {
			log.Fatalf("Failed to create node runner for %s: %v", nodeID, err)
		}
		runners = append(runners, runner)
	}

	// Start all nodes
	for _, runner := range runners {
		// Create per-node transport for gRPC, or use shared local transport
		var trans transport.DataPlane
		if useGrpc {
			trans = grpc.NewDataPlaneClient()
		} else {
			trans = nodeTransport
		}

		if err := runner.start(trans, useGrpc, cfg); err != nil {
			log.Fatalf("Failed to start node %s: %v", runner.nodeID, err)
		}

		// For local transport, register each node after it starts
		if !useGrpc {
			localTrans := nodeTransport.(*local.LocalTransport)
			localTrans.Register(runner.monsteraNode)
		}
	}

	log.Println("All nodes started successfully!")

	var httpServer *http.Server
	var sys *cowboy.System

	ctx, cancel := context.WithCancel(context.Background())

	// Create the Monstera client of the workers and of the gateway, with the transport of the nodes' type. The debug cluster
	// runs in-process and already has the config, so feed it a static provider (no polling needed).
	var clientTransport transport.DataPlane
	if useGrpc {
		clientTransport = grpc.NewDataPlaneClient()
	} else {
		clientTransport = nodeTransport
	}
	monsteraClient := monstera.NewMonsteraClient(monstera.NewStaticClusterConfigProvider(clusterConfig), clientTransport, cowboy.ClientConfig(""))
	if err := monsteraClient.Start(context.Background()); err != nil {
		log.Fatalf("Failed to start monstera client: %v", err)
	}

	// Every Ingester replica has a worker next to its core, in this process
	replicaWorkers := cfg.Workers()
	replicaWorkers.Bind(cowboy.MonsteraWorkerClients(monsteraClient))
	replicaWorkers.Start(ctx)

	// Start gateway if port is specified
	if *gatewayPort > 0 {
		log.Printf("Starting gateway on port %d...", *gatewayPort)

		sys, err = cowboy.NewGateway(cfg, monsteraClient)
		if err != nil {
			log.Fatalf("Failed to start gateway: %v", err)
		}
		if err := sys.Start(ctx); err != nil {
			log.Fatalf("Failed to start the collectors: %v", err)
		}

		httpServer = &http.Server{Addr: fmt.Sprintf(":%d", *gatewayPort), Handler: sys.Handler, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			log.Printf("Gateway listening on port %d", *gatewayPort)
			if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("Gateway server stopped: %v", err)
			}
		}()
	}

	// Setup signal handling for graceful shutdown
	cleanupDone := &sync.WaitGroup{}
	cleanupDone.Add(1)

	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGINT, syscall.SIGTERM, os.Interrupt)
	go func() {
		select {
		case <-c:
			log.Println("Received SIGINT. Shutting down...")
			cancel()

			// Stop gateway if running
			if httpServer != nil {
				log.Println("Stopping gateway...")
				_ = httpServer.Shutdown(context.Background())
			}
			if sys != nil {
				sys.Stop()
			}
			replicaWorkers.Stop()
			monsteraClient.Stop()

			// Stop all nodes
			for _, runner := range runners {
				runner.stop()
			}
		case <-ctx.Done():
		}
		cleanupDone.Done()
		log.Printf("Cleanup done")
	}()
	defer func() {
		signal.Stop(c)
		cancel()
	}()

	cleanupDone.Wait()

	log.Printf("Exiting...")
}
