package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/cache"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/hash"
)

// Replicator coordinates quorum reads/writes across replica nodes.
type Replicator struct {
	ring        *hash.Ring
	replicas    int
	readQuorum  int
	writeQuorum int
	client      *http.Client
	localID     string
	localStore  *cache.Store
}

// New creates a replicator bound to the local store.
func New(ring *hash.Ring, localID string, store *cache.Store, replicas, readQ, writeQ int) *Replicator {
	return &Replicator{
		ring:        ring,
		replicas:    replicas,
		readQuorum:  readQ,
		writeQuorum: writeQ,
		localID:     localID,
		localStore:  store,
		client:      &http.Client{Timeout: 2 * time.Second},
	}
}

type writeRequest struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
	TTL   int64  `json:"ttl_seconds"`
}

// Put replicates a value to the replica set with write quorum.
func (r *Replicator) Put(ctx context.Context, key string, value []byte, ttl time.Duration) (*cache.Entry, error) {
	targets := r.ring.LocateN(key, r.replicas)
	if len(targets) == 0 {
		return nil, fmt.Errorf("no nodes available for key %q", key)
	}

	var latest *cache.Entry
	acks := 0
	for _, node := range targets {
		entry, err := r.replicatePut(ctx, node, key, value, ttl)
		if err != nil {
			continue
		}
		acks++
		if latest == nil || entry.Version > latest.Version {
			latest = entry
		}
	}
	if acks < r.writeQuorum {
		return nil, fmt.Errorf("write quorum not met: %d/%d", acks, r.writeQuorum)
	}
	return latest, nil
}

// Get performs a quorum read and returns the newest version.
func (r *Replicator) Get(ctx context.Context, key string) (*cache.Entry, error) {
	targets := r.ring.LocateN(key, r.replicas)
	if len(targets) == 0 {
		return nil, fmt.Errorf("no nodes available for key %q", key)
	}

	var best *cache.Entry
	reads := 0
	for _, node := range targets {
		entry, err := r.fetch(ctx, node, key)
		if err != nil {
			continue
		}
		reads++
		if best == nil || entry.Version > best.Version {
			best = entry
		}
	}
	if reads < r.readQuorum {
		return nil, fmt.Errorf("read quorum not met: %d/%d", reads, r.readQuorum)
	}
	return best, nil
}

// Delete removes a key from all replicas.
func (r *Replicator) Delete(ctx context.Context, key string) error {
	targets := r.ring.LocateN(key, r.replicas)
	acks := 0
	for _, node := range targets {
		if err := r.replicateDelete(ctx, node, key); err == nil {
			acks++
		}
	}
	if acks < r.writeQuorum {
		return fmt.Errorf("delete quorum not met: %d/%d", acks, r.writeQuorum)
	}
	return nil
}

func (r *Replicator) replicatePut(ctx context.Context, node hash.Node, key string, value []byte, ttl time.Duration) (*cache.Entry, error) {
	if node.ID == r.localID {
		return r.localStore.Set(key, value, ttl)
	}
	body, _ := json.Marshal(writeRequest{
		Key:   key,
		Value: value,
		TTL:   int64(ttl.Seconds()),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, fmt.Sprintf("http://%s/internal/replicate", node.Addr), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("replicate failed: %s", string(b))
	}
	var entry cache.Entry
	if err := json.NewDecoder(resp.Body).Decode(&entry); err != nil {
		return nil, err
	}
	return &entry, nil
}

func (r *Replicator) fetch(ctx context.Context, node hash.Node, key string) (*cache.Entry, error) {
	if node.ID == r.localID {
		entry, ok := r.localStore.Get(key)
		if !ok {
			return nil, fmt.Errorf("miss")
		}
		return entry, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://%s/internal/replicate/%s", node.Addr, key), nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("miss")
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var entry cache.Entry
	if err := json.NewDecoder(resp.Body).Decode(&entry); err != nil {
		return nil, err
	}
	return &entry, nil
}

func (r *Replicator) replicateDelete(ctx context.Context, node hash.Node, key string) error {
	if node.ID == r.localID {
		if !r.localStore.Delete(key) {
			return fmt.Errorf("not found")
		}
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, fmt.Sprintf("http://%s/internal/replicate/%s", node.Addr, key), nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

// HintedHandoff stores entries for temporarily unreachable nodes.
func (r *Replicator) HintedHandoff(nodeID string, entry *cache.Entry) {
	_ = nodeID
	r.localStore.Merge(entry)
}
