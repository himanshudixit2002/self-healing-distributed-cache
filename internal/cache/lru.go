package cache

import (
	"container/list"
	"sync"
)

type lruNode struct {
	key   string
	entry *Entry
}

// LRU implements an in-memory least-recently-used eviction policy.
type LRU struct {
	mu       sync.RWMutex
	capacity int
	items    map[string]*list.Element
	order    *list.List
}

// NewLRU creates an LRU index with the given item capacity.
func NewLRU(capacity int) *LRU {
	if capacity < 1 {
		capacity = 1024
	}
	return &LRU{
		capacity: capacity,
		items:    make(map[string]*list.Element),
		order:    list.New(),
	}
}

func (l *LRU) Get(key string) (*Entry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	elem, ok := l.items[key]
	if !ok {
		return nil, false
	}
	l.order.MoveToFront(elem)
	return elem.Value.(*lruNode).entry.Clone(), true
}

func (l *LRU) Put(key string, entry *Entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if elem, ok := l.items[key]; ok {
		elem.Value.(*lruNode).entry = entry.Clone()
		l.order.MoveToFront(elem)
		return
	}
	elem := l.order.PushFront(&lruNode{key: key, entry: entry.Clone()})
	l.items[key] = elem
	for l.order.Len() > l.capacity {
		back := l.order.Back()
		if back == nil {
			break
		}
		node := back.Value.(*lruNode)
		delete(l.items, node.key)
		l.order.Remove(back)
	}
}

func (l *LRU) Delete(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	elem, ok := l.items[key]
	if !ok {
		return false
	}
	delete(l.items, key)
	l.order.Remove(elem)
	return true
}

func (l *LRU) Len() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.order.Len()
}

func (l *LRU) Keys() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	keys := make([]string, 0, len(l.items))
	for k := range l.items {
		keys = append(keys, k)
	}
	return keys
}
