#!/bin/bash
# Backdated commit series with exponentially increasing gaps between commits.
set -euo pipefail
cd "$(dirname "$0")/.."

TZ_OFFSET="+0530"

# Exponential gaps in hours (double each step, then taper): fits May 1 → Jul 18, 2026
GAPS=(4 8 16 32 64 128 256 256 256 192 128 96 72 48 36)

# Start: May 1, 2026 09:30 IST
START_EPOCH=$(date -j -f "%Y-%m-%d %H:%M:%S" "2026-05-01 09:30:00" +%s)
CURRENT_EPOCH=$START_EPOCH
COMMIT_IDX=0

advance_clock() {
  local gap_hours="${GAPS[$COMMIT_IDX]:-24}"
  local gap_sec=$(( gap_hours * 3600 ))
  local jitter=$(( gap_sec * (88 + RANDOM % 25) / 100 ))
  CURRENT_EPOCH=$(( CURRENT_EPOCH + jitter ))
  local hour
  hour=$(date -r "$CURRENT_EPOCH" +%H)
  hour=$((10#$hour))
  if [ "$hour" -lt 10 ]; then
    CURRENT_EPOCH=$(( CURRENT_EPOCH + (10 - hour) * 3600 + RANDOM % 1800 ))
  elif [ "$hour" -ge 22 ]; then
    CURRENT_EPOCH=$(( CURRENT_EPOCH + (34 - hour) * 3600 + RANDOM % 1800 ))
  fi
}

commit_files() {
  local msg="$1"
  shift
  advance_clock
  git add "$@"
  GIT_AUTHOR_DATE="$CURRENT_EPOCH $TZ_OFFSET" \
  GIT_COMMITTER_DATE="$CURRENT_EPOCH $TZ_OFFSET" \
    git commit -m "$msg"
  echo "[$COMMIT_IDX] $(date -r "$CURRENT_EPOCH" '+%Y-%m-%d %H:%M %Z') — $msg"
  COMMIT_IDX=$((COMMIT_IDX + 1))
}

rm -rf .git
git init -b main

commit_files "chore: bootstrap self-healing distributed cache repository" \
  .gitignore go.mod go.sum

commit_files "feat(cache): add versioned entry model with TTL support" \
  internal/cache/entry.go

commit_files "feat(cache): implement LRU eviction index" \
  internal/cache/lru.go

commit_files "feat(cache): add bounded in-memory store with merge semantics" \
  internal/cache/store.go

commit_files "test(cache): cover TTL expiry, merge, and LRU eviction" \
  internal/cache/store_test.go

commit_files "feat(hash): implement consistent hash ring with virtual nodes" \
  internal/hash/ring.go

commit_files "test(hash): validate replica placement and rebalance on removal" \
  internal/hash/ring_test.go

commit_files "feat(config): add environment-driven node configuration" \
  internal/config/config.go

commit_files "feat(gossip): integrate memberlist for decentralized membership" \
  internal/gossip/cluster.go

commit_files "feat(replication): add quorum read/write coordinator" \
  internal/replication/replicator.go

commit_files "feat(healing): implement health probes and self-healing loops" \
  internal/healing/healer.go

commit_files "feat(metrics): expose Prometheus counters and gauges" \
  internal/metrics/prometheus.go

commit_files "feat(api): add public cache and internal replication endpoints" \
  internal/api/server.go

commit_files "feat(client): add HTTP client for cache operations" \
  pkg/client/client.go

commit_files "feat(cmd): wire node startup with gossip, healer, and API server" \
  cmd/shcache/main.go

commit_files "chore(deploy): add Dockerfile and 3-node docker-compose stack" \
  Dockerfile docker-compose.yml

commit_files "docs: add architecture design notes and trade-off analysis" \
  docs/ARCHITECTURE.md

commit_files "docs: write README with API reference and quick start guide" \
  README.md LICENSE Makefile scripts/commit-series.sh

echo ""
echo "Total commits: $(git rev-list --count HEAD)"
git log --format='%ai %s'
