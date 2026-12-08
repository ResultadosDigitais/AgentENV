package scheduler

import (
	schedulerv1 "agentenv/services/api/proto"
)

// MostLoadedStrategy packs sandboxes: among the nodes that already passed every
// admission filter, it picks the one with the highest load, so a node fills up
// to its admission ceiling before the next one receives work. Spreading
// (least_loaded) keeps every node lightly used and none of them empty; packing
// is what lets the fleet run at high real utilization and leaves whole nodes
// idle for the pool to scale down.
//
// The admission filters, not this strategy, are what keep a packed node safe:
// it only ever chooses among nodes the resource limits admitted. The one
// pressure it adds on its own is the boot burst: a sandbox still starting is
// the most CPU- and IO-hungry moment of a microVM and the heartbeat that
// reports it lags, so each starting sandbox LOWERS the node's packing score by
// startingSandboxLoadPercent. Several creates arriving in the same heartbeat
// window therefore fan out over the fullest few nodes instead of all landing on
// one, while max_sandbox_starting_count stays the hard bound per node.
type MostLoadedStrategy struct{}

func NewMostLoadedStrategy() *MostLoadedStrategy {
	return &MostLoadedStrategy{}
}

func (s *MostLoadedStrategy) Select(nodes []RichNode, _ *schedulerv1.ScheduleRequestHint) (RichNode, error) {
	if len(nodes) == 0 {
		return RichNode{}, ErrNoNodes
	}
	best := 0
	bestScore, bestKnown := nodePackingScore(nodes[0])
	for i := 1; i < len(nodes); i++ {
		score, known := nodePackingScore(nodes[i])
		if packsBetter(score, known, nodes[i].ID, bestScore, bestKnown, nodes[best].ID) {
			best, bestScore, bestKnown = i, score, known
		}
	}
	return nodes[best], nil
}

func (s *MostLoadedStrategy) Name() string {
	return "most_loaded"
}

// packsBetter reports whether candidate a should be chosen over b. A node with
// a heartbeat always beats one without (its load cannot be read, so packing
// onto it is a guess); a higher score wins; equal scores fall back to the node
// ID so the choice is deterministic for the same snapshot set.
func packsBetter(aScore int64, aKnown bool, aID string, bScore int64, bKnown bool, bID string) bool {
	if aKnown != bKnown {
		return aKnown
	}
	if aScore != bScore {
		return aScore > bScore
	}
	return aID < bID
}

// nodePackingScore is the higher of the node's allocated-memory share and its
// real CPU pressure, in percent, minus a fixed share per sandbox still starting
// there. Allocated memory is the figure the admission ceiling bounds, so the
// fullest node by allocation is the one closest to its ceiling; real CPU breaks
// the tie for nodes whose allocation is low but whose guests are busy. known is
// false for a node without a heartbeat.
func nodePackingScore(n RichNode) (int64, bool) {
	snapshot := n.Snapshot
	if snapshot == nil {
		return 0, false
	}
	pressure := int64(snapshot.GetCpuPercent())
	if total := snapshot.GetMemoryTotalBytes(); total > 0 {
		if memoryPercent := int64(snapshot.GetAllocatedMemoryBytes() * 100 / total); memoryPercent > pressure {
			pressure = memoryPercent
		}
	}
	return pressure - int64(startingSandboxLoadPercent)*int64(snapshot.GetSandboxStartingCount()), true
}
