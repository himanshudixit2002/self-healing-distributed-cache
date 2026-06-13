package gossip

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/hash"
)

// NodeState represents the health view of a peer.
type NodeState struct {
	ID        string    `json:"id"`
	Addr      string    `json:"addr"`
	APIAddr   string    `json:"api_addr"`
	Status    string    `json:"status"`
	LastSeen  time.Time `json:"last_seen"`
	IsPrimary bool      `json:"is_primary"`
}

// Cluster maintains membership via gossip and exposes ring updates.
type Cluster struct {
	mu         sync.RWMutex
	localID    string
	localAPI   string
	list       *memberlist.Memberlist
	ring       *hash.Ring
	delegate   *eventDelegate
	onChange   func([]hash.Node)
	health     map[string]NodeState
}

type eventDelegate struct {
	cluster *Cluster
}

func (d *eventDelegate) NotifyJoin(node *memberlist.Node) {
	d.cluster.markSeen(node, "alive")
}

func (d *eventDelegate) NotifyLeave(node *memberlist.Node) {
	d.cluster.markLeft(node.Name)
}

func (d *eventDelegate) NotifyUpdate(node *memberlist.Node) {
	d.cluster.markSeen(node, "alive")
}

// NewCluster bootstraps gossip membership for a node.
func NewCluster(localID, bindAddr string, gossipPort int, ring *hash.Ring, seeds []string) (*Cluster, error) {
	cfg := memberlist.DefaultLANConfig()
	cfg.Name = localID
	cfg.BindAddr = bindAddr
	cfg.BindPort = gossipPort
	cfg.AdvertiseAddr = bindAddr
	cfg.AdvertisePort = gossipPort
	cfg.ProbeInterval = 2 * time.Second
	cfg.ProbeTimeout = 1 * time.Second
	cfg.SuspicionMult = 4

	c := &Cluster{
		localID: localID,
		ring:    ring,
		health:  make(map[string]NodeState),
	}
	c.delegate = &eventDelegate{cluster: c}
	cfg.Events = c.delegate

	list, err := memberlist.Create(cfg)
	if err != nil {
		return nil, fmt.Errorf("create memberlist: %w", err)
	}
	c.list = list

	if len(seeds) > 0 {
		if _, err := list.Join(seeds); err != nil {
			slog.Warn("gossip join partial failure", "err", err)
		}
	}

	ring.Add(hash.Node{ID: localID, Addr: fmt.Sprintf("%s:%d", bindAddr, gossipPort)})
	c.rebuildRing()
	return c, nil
}

func (c *Cluster) SetAPIAddr(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.localAPI = addr
}

func (c *Cluster) Members() []NodeState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]NodeState, 0, len(c.health))
	for _, s := range c.health {
		out = append(out, s)
	}
	return out
}

func (c *Cluster) AliveCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	count := 0
	for _, s := range c.health {
		if s.Status == "alive" {
			count++
		}
	}
	return count
}

func (c *Cluster) OnMembershipChange(fn func([]hash.Node)) {
	c.onChange = fn
}

func (c *Cluster) Shutdown() error {
	if c.list != nil {
		return c.list.Shutdown()
	}
	return nil
}

func (c *Cluster) markSeen(node *memberlist.Node, status string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	apiAddr := node.Address()
	if meta := node.Meta; len(meta) > 0 {
		var payload struct {
			APIAddr string `json:"api_addr"`
		}
		if err := json.Unmarshal(meta, &payload); err == nil && payload.APIAddr != "" {
			apiAddr = payload.APIAddr
		}
	}

	c.health[node.Name] = NodeState{
		ID:       node.Name,
		Addr:     node.Address(),
		APIAddr:  apiAddr,
		Status:   status,
		LastSeen: time.Now(),
	}
	c.rebuildRingLocked()
}

func (c *Cluster) markLeft(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if state, ok := c.health[nodeID]; ok {
		state.Status = "left"
		state.LastSeen = time.Now()
		c.health[nodeID] = state
	}
	c.ring.Remove(nodeID)
	if c.onChange != nil {
		c.onChange(c.ring.Members())
	}
}

func (c *Cluster) rebuildRing() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rebuildRingLocked()
}

func (c *Cluster) rebuildRingLocked() {
	for _, state := range c.health {
		if state.Status != "alive" {
			continue
		}
		c.ring.Add(hash.Node{ID: state.ID, Addr: state.APIAddr})
	}
	if c.onChange != nil {
		c.onChange(c.ring.Members())
	}
}

// BroadcastMeta pushes local metadata to the gossip layer.
func (c *Cluster) BroadcastMeta(apiAddr string) error {
	meta, err := json.Marshal(map[string]string{"api_addr": apiAddr})
	if err != nil {
		return err
	}
	c.list.LocalNode().Meta = meta
	return nil
}
