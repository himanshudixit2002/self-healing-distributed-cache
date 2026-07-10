# SHCache Design Notes

## Problem

Distributed caches must stay available under node failure, network partitions, and rolling deploys without manual failover or full rebuilds.

## Approach

SHCache uses a layered design:

1. **Storage layer** — Per-node LRU store with versioned entries and TTL expiry.
2. **Partition layer** — Consistent hash ring with virtual nodes; keys map to replica sets.
3. **Coordination layer** — Gossip protocol propagates membership; no central coordinator.
4. **Replication layer** — Quorum reads/writes across replica sets; internal HTTP for sync.
5. **Healing layer** — Background probes, hinted handoff, anti-entropy, and re-homing.

## Failure Modes

| Scenario | Response |
|----------|----------|
| Single node crash | Quorum still satisfied; healer re-homes keys from failed primary |
| Transient network blip | Hinted handoff retains writes until peer recovers |
| Replica drift | Anti-entropy merges newer versions by timestamp/version |
| Node join | Membership callback triggers incremental rebalance |

## Trade-offs

- **AP over CP** — Quorum tuning favors availability; split-brain is mitigated by version LWW.
- **In-memory only** — Fast but not durable; suitable for session/cache workloads.
- **HTTP replication** — Simple to debug; not as fast as dedicated RPC (future: gRPC).

## Future Work

- Persistent WAL for crash recovery
- TLS/mTLS between nodes
- Dynamic quorum adjustment under degraded clusters
- Grafana dashboard templates
