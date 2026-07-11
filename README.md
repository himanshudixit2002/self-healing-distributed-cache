# Self-Healing Distributed Cache (SHCache)

A production-oriented, self-healing distributed in-memory cache written in Go. SHCache combines consistent hashing, gossip-based membership, quorum replication, and automatic recovery to keep data available when nodes fail or rejoin.

## Features

- **Consistent hashing** with virtual nodes for minimal key movement during scale events
- **Gossip membership** via HashiCorp memberlist for decentralized cluster awareness
- **Quorum reads/writes** with configurable replication factor
- **Self-healing loops** — health probes, hinted handoff, anti-entropy sync, and key re-homing
- **Versioned entries** with TTL support and LRU eviction
- **Prometheus metrics** for hits, misses, heal events, and store pressure
- **SSE healing stream** at `/v1/healing/events` for live observability
- **Docker Compose** 3-node cluster for local experimentation

## Architecture

```
          ┌─────────────┐     gossip      ┌─────────────┐
          │   Node 1    │◄──────────────►│   Node 2    │
          │  API :8080  │                │  API :8080  │
          └──────┬──────┘                └──────┬──────┘
                 │         quorum replicate      │
                 └──────────────┬─────────────────┘
                                │
                         ┌──────▼──────┐
                         │   Node 3    │
                         │  Healer ◄───┼── health probes + anti-entropy
                         └─────────────┘
```

## Quick Start

```bash
# Run tests
make test

# Single node
make run

# 3-node cluster
make docker-up
curl -X PUT http://localhost:8081/v1/cache/user:1 -d 'alice'
curl http://localhost:8082/v1/cache/user:1
```

## API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Node health and store stats |
| GET | `/v1/cache/{key}` | Quorum read |
| PUT | `/v1/cache/{key}` | Quorum write (`?ttl=300`) |
| DELETE | `/v1/cache/{key}` | Quorum delete |
| GET | `/v1/cluster` | Gossip membership view |
| GET | `/v1/healing/events` | Server-sent healing events |

## Configuration

Environment variables (see `internal/config/config.go`):

| Variable | Default | Description |
|----------|---------|-------------|
| `SHCACHE_NODE_ID` | hostname | Unique node identifier |
| `SHCACHE_REPLICATION` | 3 | Replica count per key |
| `SHCACHE_READ_QUORUM` | 2 | Minimum reads for success |
| `SHCACHE_WRITE_QUORUM` | 2 | Minimum writes for success |
| `SHCACHE_HEAL_INTERVAL` | 10s | Health probe interval |
| `SHCACHE_ANTI_ENTROPY` | 30s | Replica sync interval |

## Self-Healing Behavior

1. **Health probes** — Each healer loop marks unreachable peers and triggers rebalancing.
2. **Key re-homing** — Keys owned by failed primaries are rewritten to the new ring owner.
3. **Hinted handoff** — Entries for temporarily down replicas are retained locally until recovery.
4. **Anti-entropy** — Periodic snapshot diff pushes missing versions across the replica set.
5. **Membership hooks** — New nodes trigger incremental rebalance without full cluster restart.

## License

MIT
