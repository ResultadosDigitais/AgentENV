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

func TestMostLoadedNeverRewardsCPUPressure(t *testing.T) {
	// A busy node with little allocated memory must not win over a node that
	// holds more memory and idles: CPU never adds to the packing score.
	nodes := []RichNode{
		{Node: Node{ID: "allocated"}, Snapshot: packSnap(10, 40, 100, 0)},
		{Node: Node{ID: "busy-cpu"}, Snapshot: packSnap(60, 20, 100, 0)},
	}
	got, _ := NewMostLoadedStrategy().Select(nodes, nil)
	if got.ID != "allocated" {
		t.Fatalf("expected allocated, got %s", got.ID)
	}
}

func TestMostLoadedStopsPackingANodeWhoseCPUIsSaturated(t *testing.T) {
	// The staging case of 08/12: the fullest node by memory sat at 92% CPU and
	// timed a boot out. Above the 60% soft limit it loses 3 points per CPU
	// point, so a cooler node with less memory wins (70-96 < 50).
	nodes := []RichNode{
		{Node: Node{ID: "hot-and-full"}, Snapshot: packSnap(92, 70, 100, 0)},
		{Node: Node{ID: "cool"}, Snapshot: packSnap(30, 50, 100, 0)},
	}
	got, _ := NewMostLoadedStrategy().Select(nodes, nil)
	if got.ID != "cool" {
		t.Fatalf("expected cool, got %s", got.ID)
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
