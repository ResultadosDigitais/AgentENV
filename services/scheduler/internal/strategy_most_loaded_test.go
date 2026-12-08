package scheduler

import (
	"testing"

	schedulerv1 "agentenv/services/api/proto"
)

func packSnap(cpuPercent uint32, allocated, total uint64, starting uint32) *schedulerv1.NodeSnapshot {
	return &schedulerv1.NodeSnapshot{
		CpuPercent:           cpuPercent,
		AllocatedMemoryBytes: allocated,
		MemoryTotalBytes:     total,
		SandboxStartingCount: starting,
	}
}

func TestMostLoadedPicksTheFullestAdmittedNode(t *testing.T) {
	nodes := []RichNode{
		{Node: Node{ID: "empty"}, Snapshot: packSnap(5, 0, 100, 0)},
		{Node: Node{ID: "full"}, Snapshot: packSnap(20, 70, 100, 0)},
		{Node: Node{ID: "half"}, Snapshot: packSnap(10, 50, 100, 0)},
	}
	got, err := NewMostLoadedStrategy().Select(nodes, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "full" {
		t.Fatalf("expected full, got %s", got.ID)
	}
}

func TestMostLoadedUsesCPUWhenItIsTheHigherPressure(t *testing.T) {
	nodes := []RichNode{
		{Node: Node{ID: "allocated"}, Snapshot: packSnap(10, 40, 100, 0)},
		{Node: Node{ID: "busy-cpu"}, Snapshot: packSnap(60, 20, 100, 0)},
	}
	got, _ := NewMostLoadedStrategy().Select(nodes, nil)
	if got.ID != "busy-cpu" {
		t.Fatalf("expected busy-cpu, got %s", got.ID)
	}
}

func TestMostLoadedSpreadsABootBurstOverTheFullestNodes(t *testing.T) {
	// 70% allocated with two boots in flight scores 40, below the 60% node
	// with none: a burst fans out instead of piling onto one node.
	nodes := []RichNode{
		{Node: Node{ID: "booting"}, Snapshot: packSnap(10, 70, 100, 2)},
		{Node: Node{ID: "steady"}, Snapshot: packSnap(10, 60, 100, 0)},
	}
	got, _ := NewMostLoadedStrategy().Select(nodes, nil)
	if got.ID != "steady" {
		t.Fatalf("expected steady, got %s", got.ID)
	}
}

func TestMostLoadedPrefersANodeWithAHeartbeat(t *testing.T) {
	nodes := []RichNode{
		{Node: Node{ID: "unknown"}},
		{Node: Node{ID: "known-empty"}, Snapshot: packSnap(0, 0, 100, 0)},
	}
	got, _ := NewMostLoadedStrategy().Select(nodes, nil)
	if got.ID != "known-empty" {
		t.Fatalf("expected known-empty, got %s", got.ID)
	}
}

func TestMostLoadedBreaksTiesByNodeID(t *testing.T) {
	nodes := []RichNode{
		{Node: Node{ID: "b"}, Snapshot: packSnap(10, 50, 100, 0)},
		{Node: Node{ID: "a"}, Snapshot: packSnap(10, 50, 100, 0)},
	}
	for i := 0; i < 3; i++ {
		got, _ := NewMostLoadedStrategy().Select(nodes, nil)
		if got.ID != "a" {
			t.Fatalf("expected a, got %s", got.ID)
		}
	}
}

func TestMostLoadedRefusesAnEmptyCandidateList(t *testing.T) {
	if _, err := NewMostLoadedStrategy().Select(nil, nil); err != ErrNoNodes {
		t.Fatalf("expected ErrNoNodes, got %v", err)
	}
}

func TestNewStrategyBuildsMostLoaded(t *testing.T) {
	if got := NewStrategy("most_loaded").Name(); got != "most_loaded" {
		t.Fatalf("expected most_loaded, got %s", got)
	}
	if got := schedulerStrategyLabel("most_loaded"); got != "most_loaded" {
		t.Fatalf("expected the most_loaded metric label, got %s", got)
	}
}
