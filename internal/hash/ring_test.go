package hash

import "testing"

func TestRingLocateN(t *testing.T) {
	ring := NewRing(64)
	ring.Add(Node{ID: "a", Addr: "127.0.0.1:8081"})
	ring.Add(Node{ID: "b", Addr: "127.0.0.1:8082"})
	ring.Add(Node{ID: "c", Addr: "127.0.0.1:8083"})

	nodes := ring.LocateN("user:42", 3)
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(nodes))
	}

	seen := map[string]bool{}
	for _, n := range nodes {
		if seen[n.ID] {
			t.Fatalf("duplicate node in replica set: %s", n.ID)
		}
		seen[n.ID] = true
	}

	primary, ok := ring.Locate("user:42")
	if !ok {
		t.Fatal("expected primary node")
	}
	if primary.ID != nodes[0].ID {
		t.Fatalf("primary mismatch: %s vs %s", primary.ID, nodes[0].ID)
	}
}

func TestRingRemoveRebalances(t *testing.T) {
	ring := NewRing(32)
	ring.Add(Node{ID: "a", Addr: "1"})
	ring.Add(Node{ID: "b", Addr: "2"})
	before := ring.LocateN("session:1", 2)
	ring.Remove("a")
	after := ring.LocateN("session:1", 2)
	if len(after) != 1 {
		t.Fatalf("expected 1 node after removal, got %d", len(after))
	}
	if before[0].ID == after[0].ID && len(before) > 1 && before[1].ID == after[0].ID {
		t.Fatal("expected relocation after node removal")
	}
}
