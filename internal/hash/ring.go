package hash

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"sync"
)

// Node represents a cluster member on the consistent hash ring.
type Node struct {
	ID   string
	Addr string
}

// Ring maps keys to nodes using consistent hashing with virtual nodes.
type Ring struct {
	mu           sync.RWMutex
	virtualNodes int
	nodes        map[string]Node
	hashes       []uint64
	lookup       map[uint64]string
}

// NewRing creates an empty hash ring.
func NewRing(virtualNodes int) *Ring {
	if virtualNodes < 1 {
		virtualNodes = 128
	}
	return &Ring{
		virtualNodes: virtualNodes,
		nodes:        make(map[string]Node),
		lookup:       make(map[uint64]string),
	}
}

// Add inserts or updates a node and rebuilds the ring.
func (r *Ring) Add(node Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[node.ID] = node
	r.rebuild()
}

// Remove deletes a node from the ring.
func (r *Ring) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.nodes, nodeID)
	r.rebuild()
}

// Members returns all registered nodes sorted by ID.
func (r *Ring) Members() []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Locate returns the primary node for a key.
func (r *Ring) Locate(key string) (Node, bool) {
	nodes := r.LocateN(key, 1)
	if len(nodes) == 0 {
		return Node{}, false
	}
	return nodes[0], true
}

// LocateN returns up to n distinct nodes responsible for a key.
func (r *Ring) LocateN(key string, n int) []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.hashes) == 0 || n <= 0 {
		return nil
	}

	hash := hashKey(key)
	idx := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= hash })
	if idx == len(r.hashes) {
		idx = 0
	}

	seen := make(map[string]struct{})
	out := make([]Node, 0, n)
	for i := 0; i < len(r.hashes) && len(out) < n; i++ {
		pos := (idx + i) % len(r.hashes)
		nodeID := r.lookup[r.hashes[pos]]
		if _, ok := seen[nodeID]; ok {
			continue
		}
		seen[nodeID] = struct{}{}
		out = append(out, r.nodes[nodeID])
	}
	return out
}

func (r *Ring) rebuild() {
	r.hashes = r.hashes[:0]
	r.lookup = make(map[uint64]string, len(r.nodes)*r.virtualNodes)

	for _, node := range r.nodes {
		for v := 0; v < r.virtualNodes; v++ {
			h := hashKey(node.ID + "#" + itoa(v))
			r.hashes = append(r.hashes, h)
			r.lookup[h] = node.ID
		}
	}
	sort.Slice(r.hashes, func(i, j int) bool { return r.hashes[i] < r.hashes[j] })
}

func hashKey(key string) uint64 {
	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(sum[:8])
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	buf := [20]byte{}
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
