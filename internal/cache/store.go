package cache

import (
	"sync"
	"sync/atomic"
	"time"
)

// Store is the local authoritative cache for a node.
type Store struct {
	mu        sync.RWMutex
	lru       *LRU
	version   atomic.Uint64
	maxBytes  int64
	usedBytes int64
	now       func() time.Time
}

// NewStore creates a bounded in-memory store.
func NewStore(maxItems int, maxBytes int64) *Store {
	return &Store{
		lru:      NewLRU(maxItems),
		maxBytes: maxBytes,
		now:      time.Now,
	}
}

// Get returns a live entry if present and not expired.
func (s *Store) Get(key string) (*Entry, bool) {
	entry, ok := s.lru.Get(key)
	if !ok {
		return nil, false
	}
	if entry.IsExpired(s.now()) {
		s.Delete(key)
		return nil, false
	}
	return entry, true
}

// Set upserts a value with optional TTL.
func (s *Store) Set(key string, value []byte, ttl time.Duration) (*Entry, error) {
	now := s.now()
	entry := &Entry{
		Key:       key,
		Value:     append([]byte(nil), value...),
		Version:   s.version.Add(1),
		CreatedAt: now,
		UpdatedAt: now,
	}
	if ttl > 0 {
		entry.ExpiresAt = now.Add(ttl)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	delta := int64(len(value))
	if existing, ok := s.lru.Get(key); ok {
		delta -= int64(len(existing.Value))
	}
	if s.maxBytes > 0 && s.usedBytes+delta > s.maxBytes {
		s.evictUntil(delta)
	}

	s.lru.Put(key, entry)
	s.usedBytes += delta
	return entry.Clone(), nil
}

// Delete removes a key from the store.
func (s *Store) Delete(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.lru.Get(key)
	if !ok {
		return false
	}
	s.usedBytes -= int64(len(entry.Value))
	return s.lru.Delete(key)
}

// Snapshot returns all non-expired entries for anti-entropy sync.
func (s *Store) Snapshot() []*Entry {
	keys := s.lru.Keys()
	out := make([]*Entry, 0, len(keys))
	now := s.now()
	for _, key := range keys {
		entry, ok := s.lru.Get(key)
		if !ok || entry.IsExpired(now) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

// Merge applies a remote entry using last-write-wins by version.
func (s *Store) Merge(remote *Entry) bool {
	if remote == nil {
		return false
	}
	local, ok := s.lru.Get(remote.Key)
	if ok && local.Version >= remote.Version {
		return false
	}
	s.lru.Put(remote.Key, remote.Clone())
	return true
}

// Stats exposes basic store metrics.
func (s *Store) Stats() (items int, bytes int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lru.Len(), s.usedBytes
}

func (s *Store) evictUntil(required int64) {
	for s.usedBytes+required > s.maxBytes && s.lru.Len() > 0 {
		keys := s.lru.Keys()
		if len(keys) == 0 {
			break
		}
		victim := keys[len(keys)-1]
		if entry, ok := s.lru.Get(victim); ok {
			s.usedBytes -= int64(len(entry.Value))
		}
		s.lru.Delete(victim)
	}
}

// PurgeExpired removes all TTL-expired entries.
func (s *Store) PurgeExpired() int {
	removed := 0
	now := s.now()
	for _, key := range s.lru.Keys() {
		entry, ok := s.lru.Get(key)
		if !ok {
			continue
		}
		if entry.IsExpired(now) {
			s.Delete(key)
			removed++
		}
	}
	return removed
}
