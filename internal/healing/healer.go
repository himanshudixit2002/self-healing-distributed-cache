package healing

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/cache"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/gossip"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/hash"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/replication"
)

// HealthChecker probes peer nodes and marks them unhealthy.
type HealthChecker struct {
	cluster *gossip.Cluster
	timeout time.Duration
	client  *http.Client
}

func NewHealthChecker(cluster *gossip.Cluster, timeout time.Duration) *HealthChecker {
	return &HealthChecker{
		cluster: cluster,
		timeout: timeout,
		client:  &http.Client{Timeout: timeout},
	}
}

func (h *HealthChecker) Probe(ctx context.Context, apiAddr string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddr+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// Healer orchestrates automatic recovery workflows.
type Healer struct {
	mu          sync.Mutex
	ring        *hash.Ring
	store       *cache.Store
	replicator  *replication.Replicator
	checker     *HealthChecker
	interval    time.Duration
	antiEntropy time.Duration
	stop        chan struct{}
	wg          sync.WaitGroup
	events      chan Event
}

// Event describes a self-healing action.
type Event struct {
	Type      string    `json:"type"`
	NodeID    string    `json:"node_id,omitempty"`
	Key       string    `json:"key,omitempty"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

// NewHealer wires recovery loops.
func NewHealer(ring *hash.Ring, store *cache.Store, rep *replication.Replicator, checker *HealthChecker, interval, antiEntropy time.Duration) *Healer {
	return &Healer{
		ring:        ring,
		store:       store,
		replicator:  rep,
		checker:     checker,
		interval:    interval,
		antiEntropy: antiEntropy,
		stop:        make(chan struct{}),
		events:      make(chan Event, 128),
	}
}

func (h *Healer) Events() <-chan Event {
	return h.events
}

func (h *Healer) Start(ctx context.Context) {
	h.wg.Add(2)
	go h.runHealthLoop(ctx)
	go h.runAntiEntropy(ctx)
}

func (h *Healer) Stop() {
	close(h.stop)
	h.wg.Wait()
}

func (h *Healer) emit(ev Event) {
	ev.Timestamp = time.Now()
	select {
	case h.events <- ev:
	default:
		slog.Warn("healing event dropped", "type", ev.Type)
	}
}

func (h *Healer) runHealthLoop(ctx context.Context) {
	defer h.wg.Done()
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-h.stop:
			return
		case <-ticker.C:
			h.reconcileFailedNodes(ctx)
			h.store.PurgeExpired()
		}
	}
}

func (h *Healer) runAntiEntropy(ctx context.Context) {
	defer h.wg.Done()
	ticker := time.NewTicker(h.antiEntropy)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-h.stop:
			return
		case <-ticker.C:
			h.syncReplicaGaps(ctx)
		}
	}
}

func (h *Healer) reconcileFailedNodes(ctx context.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, node := range h.ring.Members() {
		if !h.checker.Probe(ctx, node.Addr) {
			h.emit(Event{Type: "node_unhealthy", NodeID: node.ID, Message: "probe failed, scheduling rebalance"})
			h.rebalanceKeysForNode(ctx, node)
		}
	}
}

func (h *Healer) rebalanceKeysForNode(ctx context.Context, failed hash.Node) {
	for _, entry := range h.store.Snapshot() {
		primary, ok := h.ring.Locate(entry.Key)
		if !ok {
			continue
		}
		if primary.ID == failed.ID {
			h.emit(Event{Type: "key_rehome", Key: entry.Key, Message: "migrating key away from failed primary"})
			_, _ = h.replicator.Put(ctx, entry.Key, entry.Value, time.Until(entry.ExpiresAt))
		}
	}
}

func (h *Healer) syncReplicaGaps(ctx context.Context) {
	snapshot := h.store.Snapshot()
	for _, entry := range snapshot {
		targets := h.ring.LocateN(entry.Key, 3)
		for _, node := range targets {
			if node.Addr == "" {
				continue
			}
			if !h.checker.Probe(ctx, node.Addr) {
				h.replicator.HintedHandoff(node.ID, entry)
				h.emit(Event{Type: "hinted_handoff", NodeID: node.ID, Key: entry.Key, Message: "queued entry for recovery"})
			}
		}
	}
}

// OnNodeJoin triggers proactive data migration when membership grows.
func (h *Healer) OnNodeJoin(nodes []hash.Node) {
	h.emit(Event{Type: "membership_change", Message: "cluster resized, running incremental rebalance"})
	for _, entry := range h.store.Snapshot() {
		if _, ok := h.ring.Locate(entry.Key); ok {
			_, _ = h.replicator.Put(context.Background(), entry.Key, entry.Value, time.Until(entry.ExpiresAt))
		}
	}
	_ = nodes
}
