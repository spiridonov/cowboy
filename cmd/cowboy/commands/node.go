package commands

import (
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/evrblk/monstera"
	monstera_grpc "github.com/evrblk/monstera/transport/grpc"
	"github.com/evrblk/yellowstone-common/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/cowboy"
	"github.com/spiridonov/cowboy/pkg/localstore"
	"github.com/spiridonov/cowboy/pkg/nodehealth"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/workers"
)

var nodeCmdCfg struct {
	prometheusListenAddr  string
	pprofListenAddr       string
	monsteraListenAddress string
	nodes                 monsteraNodesFlags
	zone                  string
	system                systemFlags
	log                   logFlags
	coreLog               nodeCoreLogFlags
	raft                  raftFlags
}

var nodeCmd = &cobra.Command{
	Use:   "node",
	Short: "Run Monstera node with Cowboy cores",
	Run: func(cmd *cobra.Command, args []string) {
		baseLogger := setupLogger(nodeCmdCfg.log).With("service_name", "node")
		baseLogger.Info("Initializing Cowboy Node server", "address", nodeCmdCfg.monsteraListenAddress)

		// Metrics
		monstera.RegisterMetrics(prometheus.DefaultRegisterer)
		coreapis.RegisterMetrics(prometheus.DefaultRegisterer)
		localstore.RegisterMetrics(prometheus.DefaultRegisterer)
		workers.RegisterMetrics(prometheus.DefaultRegisterer)
		// what the host says when the process stalls: the pressure and memory events of its cgroup, the devices of the data and Raft-log
		// directories, the network, and a canary that counts the times the whole process did not run (DESIGN.md 11.3)
		nodehealth.Register(context.Background(), prometheus.DefaultRegisterer, nodeCmdCfg.system.dataDir, filepath.Join(nodeCmdCfg.system.dataDir, "raft"))
		metricsSrv := metrics.NewMetricsServer(nodeCmdCfg.prometheusListenAddr)
		metricsSrv.Start()
		stopPprof := startPprof(nodeCmdCfg.pprofListenAddr, baseLogger)

		// Shared Badger store for the application cores, with a node-local registry
		// handing out a stable prefix per replica
		dataStore, err := nodestore.Open(filepath.Join(nodeCmdCfg.system.dataDir, "cores"))
		if err != nil {
			baseLogger.Error(err.Error())
			os.Exit(1)
		}

		cfg, err := nodeCmdCfg.system.config()
		if err != nil {
			baseLogger.Error(err.Error())
			os.Exit(1)
		}
		cfg.Logger = baseLogger.With("component", "worker")
		if err := cfg.Prepare(); err != nil {
			baseLogger.Error(err.Error())
			os.Exit(1)
		}
		applicationDescriptors := cfg.ApplicationDescriptors(dataStore)

		transport := monstera_grpc.NewDataPlaneClient()

		coreLogPolicy, coreLogDestination := setupCoreLogging(nodeCmdCfg.coreLog)
		monsteraNodeConfig := monstera.DefaultMonsteraNodeConfig
		monsteraNodeConfig.CoreLogPolicy = coreLogPolicy
		monsteraNodeConfig.CoreLogDestination = coreLogDestination
		if err := nodeCmdCfg.raft.apply(&monsteraNodeConfig); err != nil {
			baseLogger.Error(err.Error())
			os.Exit(1)
		}
		baseLogger.Info("Raft", "store", nodeCmdCfg.raft.store, "commit_timeout", monsteraNodeConfig.RaftCommitTimeout, "heartbeat_timeout", monsteraNodeConfig.RaftHeartbeatTimeout, "election_timeout", monsteraNodeConfig.RaftElectionTimeout, "leader_lease_timeout", monsteraNodeConfig.RaftLeaderLeaseTimeout)

		monsteraNode, err := monstera.NewNode(nodeCmdCfg.system.dataDir, applicationDescriptors, monsteraNodeConfig, transport)
		if err != nil {
			baseLogger.Error("failed to create Monstera node", "error", err)
			os.Exit(1)
		}

		monsteraNode.Start()

		// The Ingester cores of this node each have a worker next to them, which downloads the shard's slices into a local
		// store of its own and answers recent reads from it, and, on the replica that leads the shard, a shard worker that polls,
		// flushes and reports (DESIGN.md 9.2). The workers call the four applications, so the node is also a client of the cluster, in the
		// zone of the node (--zone).
		discovery, err := buildNodeDiscovery(nodeCmdCfg.nodes)
		if err != nil {
			baseLogger.Error(err.Error())
			os.Exit(1)
		}
		adminClient := monstera_grpc.NewAdminClient()
		provider := monstera.NewPollingClusterConfigProvider(discovery, adminClient, monstera.PollingOptions{})
		monsteraClient := monstera.NewMonsteraClient(provider, monstera_grpc.NewDataPlaneClient(), clientConfig(nodeCmdCfg.zone))
		workerCtx, stopWorkers := context.WithCancel(context.Background())
		defer stopWorkers()
		if err := monsteraClient.Start(workerCtx); err != nil {
			baseLogger.Error("failed to start the Monstera client", "error", err)
			os.Exit(1)
		}
		replicaWorkers := cfg.Workers()
		replicaWorkers.Bind(cowboy.MonsteraWorkerClients(monsteraClient))
		replicaWorkers.Start(workerCtx)

		monsteraServer := monstera_grpc.NewGrpcServer(monsteraNode, monstera_grpc.WithServerLogger(baseLogger.With("component", "monstera-grpc")))

		cleanupDone := &sync.WaitGroup{}
		cleanupDone.Add(1)

		ctx, cancel := context.WithCancel(context.Background())
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM, os.Interrupt)
		go func() {
			select {
			case <-c:
				baseLogger.Info("Received SIGINT. Shutting down")
				cancel()
				stopWorkers()
				replicaWorkers.Stop()
				monsteraClient.Stop()
				adminClient.Close()
				monsteraNode.Stop()
				monsteraServer.Stop()
				dataStore.Close()
				metricsSrv.Stop()
				stopPprof()
			case <-ctx.Done():
			}
			cleanupDone.Done()
			baseLogger.Info("Cleanup done")
		}()
		defer func() {
			signal.Stop(c)
			cancel()
		}()

		err = monsteraServer.Serve(nodeCmdCfg.monsteraListenAddress)
		if err != nil {
			baseLogger.Info("Monstera server stopped", "error", err)
		} else {
			baseLogger.Info("Monstera server stopped")
		}

		cleanupDone.Wait()

		baseLogger.Info("Exiting")
	},
}

func init() {
	runCmd.AddCommand(nodeCmd)

	addPprofFlag(nodeCmd, &nodeCmdCfg.pprofListenAddr)
	nodeCmd.PersistentFlags().StringVarP(&nodeCmdCfg.prometheusListenAddr, "prometheus-listen-addr", "", ":2112", "Prometheus metrics bind address")
	nodeCmd.PersistentFlags().StringVarP(&nodeCmdCfg.monsteraListenAddress, "monstera-listen-addr", "", ":9000", "Monstera gRPC bind address")

	addMonsteraNodesFlags(nodeCmd, &nodeCmdCfg.nodes)
	addZoneFlag(nodeCmd, &nodeCmdCfg.zone)
	addSystemFlags(nodeCmd, &nodeCmdCfg.system)
	addWorkerFlags(nodeCmd, &nodeCmdCfg.system)
	addLogFlags(nodeCmd, &nodeCmdCfg.log)
	addNodeCoreLogFlags(nodeCmd, &nodeCmdCfg.coreLog)
	addRaftFlags(nodeCmd, &nodeCmdCfg.raft)
}
