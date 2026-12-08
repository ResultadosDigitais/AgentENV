package scheduler

import (
	"testing"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"
)

// A 113 GiB node with 32 GiB of active sandboxes and 80 GiB of paused ones,
// the shape the staging fleet showed on 08/12: with the 8 GiB margin the
// including-paused ceiling is 105 GiB, so counting every paused byte refuses a
// node whose RAM is almost empty.
func pausedHeavySnapshot() *schedulerv1.NodeSnapshot {
	return &schedulerv1.NodeSnapshot{
		MemoryTotalBytes:           113 * gib,
		AllocatedMemoryBytes:       32 * gib,
		MemoryUsedBytes:            40 * gib,
		PausedAllocatedMemoryBytes: 80 * gib,
		CpuCount:                   14,
	}
}

func pausedWeightLimit(percent *uint32) *config.NodeResourceLimit {
	margin := uint64(8) * gib
	return &config.NodeResourceLimit{
		MaxAllocatedMemoryMarginBytes: &margin,
		PausedMemoryAdmissionPercent:  percent,
	}
}

func TestPausedMemoryCountsInFullByDefault(t *testing.T) {
	node := RichNode{Node: Node{ID: "n1"}, Snapshot: pausedHeavySnapshot()}
	violation, violated := limitViolated(node, pausedWeightLimit(nil))
	if !violated || violation.Limit != limitMaxAllocatedMemoryIncludingPaused {
		t.Fatalf("expected the including-paused memory refusal, got %+v violated=%v", violation, violated)
	}
	if admitted, reason := EvaluateShapeAdmission(node, 8*gib, 2, pausedWeightLimit(nil)); admitted || reason != ReasonMemoryAllocated {
		t.Fatalf("expected the published verdict to refuse with %s, got admitted=%v reason=%s", ReasonMemoryAllocated, admitted, reason)
	}
}

func TestPausedMemoryAtAQuarterAdmitsTheNode(t *testing.T) {
	quarter := uint32(25)
	node := RichNode{Node: Node{ID: "n1"}, Snapshot: pausedHeavySnapshot()}
	// 32 active + 25% of 80 paused = 52 GiB, under the 105 GiB ceiling.
	if violation, violated := limitViolated(node, pausedWeightLimit(&quarter)); violated {
		t.Fatalf("expected the node admitted, got %+v", violation)
	}
	if admitted, reason := EvaluateShapeAdmission(node, 32*gib, 4, pausedWeightLimit(&quarter)); !admitted {
		t.Fatalf("expected a 32 GiB shape admitted, got reason %s", reason)
	}
}

func TestPausedMemoryWeightNeverLiftsTheActiveCeiling(t *testing.T) {
	zero := uint32(0)
	snapshot := pausedHeavySnapshot()
	snapshot.AllocatedMemoryBytes = 106 * gib
	node := RichNode{Node: Node{ID: "n1"}, Snapshot: snapshot}
	// Ignoring paused memory entirely still refuses a node whose ACTIVE
	// reservations alone cross the 105 GiB ceiling.
	violation, violated := limitViolated(node, pausedWeightLimit(&zero))
	if !violated || violation.Limit != limitMaxAllocatedMemoryIncludingPaused {
		t.Fatalf("expected the active set to keep the refusal, got %+v violated=%v", violation, violated)
	}
}
