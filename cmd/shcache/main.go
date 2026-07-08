package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/api"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/cache"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/config"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/gossip"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/hash"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/healing"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/metrics"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/replication"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(1)
	}

	ring := hash.NewRing(cfg.VirtualNodes)
	store := cache.NewStore(cfg.MaxMemoryMB*128, int64(cfg.MaxMemoryMB)*1024*1024)
	rep := replication.New(ring, cfg.NodeID, store, cfg.Replication, cfg.ReadQuorum, cfg.WriteQuorum)

	cluster, err := gossip.NewCluster(cfg.NodeID, cfg.BindAddr, cfg.GossipPort, ring, cfg.SeedNodes)
	if err != nil {
		slog.Error("gossip", "err", err)
		os.Exit(1)
	}
	apiAddr := fmt.Sprintf("%s:%d", cfg.BindAddr, cfg.APIPort)
	if err := cluster.BroadcastMeta(apiAddr); err != nil {
		slog.Warn("broadcast meta", "err", err)
	}
	cluster.SetAPIAddr(apiAddr)

	mreg := metrics.NewRegistry()
	checker := healing.NewHealthChecker(cluster, cfg.HealthTimeout)
	healer := healing.NewHealer(ring, store, rep, checker, cfg.HealInterval, cfg.AntiEntropyRate)
	cluster.OnMembershipChange(healer.OnNodeJoin)

	server := api.NewServer(store, rep, cluster, healer, mreg, cfg.DefaultTTL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	healer.Start(ctx)

	apiServer := &http.Server{
		Addr:              cfg.APIAddr(),
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	var metricsServer *http.Server
	if cfg.EnableMetrics {
		metricsServer = &http.Server{
			Addr:              cfg.MetricsAddr(),
			Handler:           mreg.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			slog.Info("metrics listening", "addr", cfg.MetricsAddr())
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("metrics server", "err", err)
			}
		}()
	}

	go func() {
		slog.Info("api listening", "addr", cfg.APIAddr(), "node", cfg.NodeID)
		if err := apiServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("api server", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	healer.Stop()
	_ = apiServer.Shutdown(shutdownCtx)
	if metricsServer != nil {
		_ = metricsServer.Shutdown(shutdownCtx)
	}
	_ = cluster.Shutdown()
	slog.Info("shutdown complete")
}
