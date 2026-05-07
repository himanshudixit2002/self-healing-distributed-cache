package cache_test

import (
	"testing"
	"time"

	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/cache"
)

func TestStoreTTLExpiry(t *testing.T) {
	store := cache.NewStore(100, 1<<20)
	store.Set("temp", []byte("value"), 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if _, ok := store.Get("temp"); ok {
		t.Fatal("expected expired key to be evicted")
	}
}

func TestStoreMergeLastWriteWins(t *testing.T) {
	store := cache.NewStore(100, 1<<20)
	store.Set("k", []byte("v1"), 0)
	store.Merge(&cache.Entry{Key: "k", Value: []byte("v2"), Version: 99})
	entry, ok := store.Get("k")
	if !ok || string(entry.Value) != "v2" {
		t.Fatalf("expected merged value v2, got %v ok=%v", entry, ok)
	}
	store.Merge(&cache.Entry{Key: "k", Value: []byte("old"), Version: 1})
	entry, _ = store.Get("k")
	if string(entry.Value) != "v2" {
		t.Fatal("stale merge should be ignored")
	}
}

func TestLRUEviction(t *testing.T) {
	lru := cache.NewLRU(2)
	lru.Put("a", &cache.Entry{Key: "a", Value: []byte("1")})
	lru.Put("b", &cache.Entry{Key: "b", Value: []byte("2")})
	lru.Put("c", &cache.Entry{Key: "c", Value: []byte("3")})
	if _, ok := lru.Get("a"); ok {
		t.Fatal("expected LRU eviction of key a")
	}
}
