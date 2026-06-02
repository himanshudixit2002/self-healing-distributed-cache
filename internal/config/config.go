package config

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration for a cache node.
type Config struct {
	NodeID          string
	BindAddr        string
	APIPort         int
	GossipPort      int
	MetricsPort     int
	Replication     int
	ReadQuorum      int
	WriteQuorum     int
	MaxMemoryMB     int
	DefaultTTL      time.Duration
	HealInterval    time.Duration
	HealthTimeout   time.Duration
	VirtualNodes    int
	SeedNodes       []string
	DataDir         string
	EnableMetrics   bool
	AntiEntropyRate time.Duration
}

// Load parses CLI flags and environment overrides.
func Load() (*Config, error) {
	cfg := &Config{
		NodeID:          envOr("SHCACHE_NODE_ID", hostname()),
		BindAddr:        envOr("SHCACHE_BIND_ADDR", "0.0.0.0"),
		APIPort:         envInt("SHCACHE_API_PORT", 8080),
		GossipPort:      envInt("SHCACHE_GOSSIP_PORT", 7946),
		MetricsPort:     envInt("SHCACHE_METRICS_PORT", 9090),
		Replication:     envInt("SHCACHE_REPLICATION", 3),
		ReadQuorum:      envInt("SHCACHE_READ_QUORUM", 2),
		WriteQuorum:     envInt("SHCACHE_WRITE_QUORUM", 2),
		MaxMemoryMB:     envInt("SHCACHE_MAX_MEMORY_MB", 256),
		DefaultTTL:      envDuration("SHCACHE_DEFAULT_TTL", 5*time.Minute),
		HealInterval:    envDuration("SHCACHE_HEAL_INTERVAL", 10*time.Second),
		HealthTimeout:   envDuration("SHCACHE_HEALTH_TIMEOUT", 3*time.Second),
		VirtualNodes:    envInt("SHCACHE_VIRTUAL_NODES", 150),
		DataDir:         envOr("SHCACHE_DATA_DIR", "./data"),
		EnableMetrics:   envBool("SHCACHE_ENABLE_METRICS", true),
		AntiEntropyRate: envDuration("SHCACHE_ANTI_ENTROPY", 30*time.Second),
	}

	flag.StringVar(&cfg.BindAddr, "bind", cfg.BindAddr, "bind address")
	flag.IntVar(&cfg.APIPort, "api-port", cfg.APIPort, "HTTP API port")
	flag.IntVar(&cfg.GossipPort, "gossip-port", cfg.GossipPort, "gossip port")
	flag.IntVar(&cfg.MetricsPort, "metrics-port", cfg.MetricsPort, "Prometheus metrics port")
	flag.IntVar(&cfg.Replication, "replication", cfg.Replication, "replica count per key")
	flag.IntVar(&cfg.ReadQuorum, "read-quorum", cfg.ReadQuorum, "minimum replicas for read")
	flag.IntVar(&cfg.WriteQuorum, "write-quorum", cfg.WriteQuorum, "minimum replicas for write")
	flag.IntVar(&cfg.MaxMemoryMB, "max-memory-mb", cfg.MaxMemoryMB, "LRU memory cap in MB")
	flag.Parse()

	if cfg.ReadQuorum > cfg.Replication {
		return nil, fmt.Errorf("read quorum (%d) exceeds replication factor (%d)", cfg.ReadQuorum, cfg.Replication)
	}
	if cfg.WriteQuorum > cfg.Replication {
		return nil, fmt.Errorf("write quorum (%d) exceeds replication factor (%d)", cfg.WriteQuorum, cfg.Replication)
	}
	return cfg, nil
}

func (c *Config) APIAddr() string {
	return fmt.Sprintf("%s:%d", c.BindAddr, c.APIPort)
}

func (c *Config) GossipAddr() string {
	return fmt.Sprintf("%s:%d", c.BindAddr, c.GossipPort)
}

func (c *Config) MetricsAddr() string {
	return fmt.Sprintf("%s:%d", c.BindAddr, c.MetricsPort)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "node-unknown"
	}
	return h
}
