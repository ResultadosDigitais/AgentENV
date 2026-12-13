package scheduler

import (
	"context"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// OPSAI-10759. The "memory" shape admission mode decides the memory ceiling on
// create AND resume and leaves every other layer observed.
//
// WHY IT EXISTS (measured on staging, 13/12/2026 02:0xZ): the overlay declared
// `shape_admission: shadow`, and in shadow `ScheduleResume` admits the owner
// BEFORE evaluating any limit (service.go, the `ShapeAdmissionShadow().` branch).
// Measured 54 min after the 13/12 01:11Z apply: 5shnz at 177.6% allocated and
// the runtime cgroup at 115317 of 115324 MiB, k79p6 at 142.1% from empty — the
// paused sandboxes resumed into a node whose cgroup they overflowed, and the
// OOM killed every VM of the node. The memory of every microVM is charged to
// the runtime cgroup, so a memory ceiling that is only observed is an OOM.

// memoryCeilingResumeLimit is the ceiling the resume tests share: 80% of the
// 100 GiB capacity base the fixtures publish.
func memoryCeilingResumeLimit() *config.NodeResourceLimit {
	limit := admissionLimit(false)
	limit.ShapeAdmission = strPtr(config.ShapeAdmissionMemory)
	return limit
}

// heartbeatWithPausedCPU publishes an owner whose real CPU use is above
// max_cpu_used_percent while its memory still fits the ceiling.
func heartbeatWithPausedCPU(t *testing.T, service *Service, allocatedGiB, pausedGiB uint64, cpuPercent uint32) {
	t.Helper()
	if _, err := service.Heartbeat(context.Background(), &schedulerv1.HeartbeatRequest{
		NodeId:            "owner",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-owner",
		Snapshot: &schedulerv1.NodeSnapshot{
			Status:               schedulerv1.NodeStatus_NODE_STATUS_READY,
			MemoryTotalBytes:     100 * gib,
			AllocatedMemoryBytes: allocatedGiB * gib,
			MemoryUsedBytes:      allocatedGiB * gib,
			CpuPercent:           cpuPercent,
			CpuCount:             16,
		},
		SandboxIds: []string{"sbx-1"},
		PausedSandboxes: []*schedulerv1.PausedSandboxResources{
			{SandboxId: "sbx-1", CpuCount: 4, MemoryBytes: pausedGiB * gib},
		},
	}); err != nil {
		t.Fatalf("heartbeat failed: %v", err)
	}
}

// A resume whose paused shape overflows the ceiling is deferred by name on its
// owner. 70 GiB allocated + a 16 GiB shape is 86% of the 80 GiB ceiling.
func TestMemoryAdmissionResumeDefersOverCeiling(t *testing.T) {
	service, _ := newResumeService(t, twoNodesCapacity(), memoryCeilingResumeLimit())
	heartbeatWithPaused(t, service, "owner", "sbx-1", 70, 16)

	resp, err := service.ScheduleResume(context.Background(), &schedulerv1.ScheduleResumeRequest{SandboxId: "sbx-1"})
	if err != nil {
		t.Fatalf("schedule resume failed: %v", err)
	}
	if resp.GetAdmitted() {
		t.Fatalf("resume over the memory ceiling was admitted: %+v", resp)
	}
	if resp.GetNode().GetNodeId() != "owner" {
		t.Fatalf("the deferral must name the owner, got %q", resp.GetNode().GetNodeId())
	}
	if got := resp.GetReason(); got != ReasonMemoryAllocated {
		t.Fatalf("deferral reason = %q, want %q", got, ReasonMemoryAllocated)
	}
	if resp.GetReservationId() != "" {
		t.Fatalf("a deferred resume must not reserve capacity, got %q", resp.GetReservationId())
	}
	if node, ok, _ := service.store.Get("sbx-1", time.Now()); !ok || node.ID != "owner" {
		t.Fatalf("a deferred resume must not move the binding, got %+v ok=%v", node, ok)
	}
}

// The defect this mode closes: shadow admits the SAME resume unconditionally,
// because its branch returns before evaluating any limit. This case is the
// negative control that keeps the mode from silently degrading to shadow.
func TestShadowAdmitsTheResumeMemoryModeDefers(t *testing.T) {
	limit := admissionLimit(false)
	limit.ShapeAdmission = strPtr(config.ShapeAdmissionShadow)
	service, _ := newResumeService(t, twoNodesCapacity(), limit)
	heartbeatWithPaused(t, service, "owner", "sbx-1", 70, 16)

	resp, err := service.ScheduleResume(context.Background(), &schedulerv1.ScheduleResumeRequest{SandboxId: "sbx-1"})
	if err != nil {
		t.Fatalf("schedule resume failed: %v", err)
	}
	if !resp.GetAdmitted() || resp.GetNode().GetNodeId() != "owner" {
		t.Fatalf("shadow must keep admitting the owner (the 13/12 defect), got %+v", resp)
	}
}

// A create whose resolved template shape overflows the ceiling is refused; the
// same create is admitted in shadow, which only observes the verdict.
func TestMemoryAdmissionCreateRefusesOverCeiling(t *testing.T) {
	limit := &config.NodeResourceLimit{
		MaxMemoryAllocatedPercent: uint32Ptr(100),
		MemoryCapacitySource:      strPtr(config.MemoryCapacitySourceTotal),
		ShapeAdmission:            strPtr(config.ShapeAdmissionMemory),
	}
	service := newReservationService(t, limit, true, nil, "525v")
	heartbeatSnapshot(t, service, "525v", &schedulerv1.NodeSnapshot{
		MemoryTotalBytes:     100 * gib,
		AllocatedMemoryBytes: 96 * gib,
		MemoryUsedBytes:      96 * gib,
		CpuCount:             32,
	}, nil, nil)

	_, err := service.Schedule(context.Background(), &schedulerv1.ScheduleRequest{Hint: resolvedHint(32, 8)})
	if err == nil {
		t.Fatal("a 32 GiB create on a node at 96% of the ceiling was admitted")
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("schedule error = %v, want Unavailable", err)
	}

	shadow := &config.NodeResourceLimit{
		MaxMemoryAllocatedPercent: uint32Ptr(100),
		MemoryCapacitySource:      strPtr(config.MemoryCapacitySourceTotal),
		ShapeAdmission:            strPtr(config.ShapeAdmissionShadow),
	}
	shadowService := newReservationService(t, shadow, true, nil, "525v")
	heartbeatSnapshot(t, shadowService, "525v", &schedulerv1.NodeSnapshot{
		MemoryTotalBytes:     100 * gib,
		AllocatedMemoryBytes: 96 * gib,
		MemoryUsedBytes:      96 * gib,
		CpuCount:             32,
	}, nil, nil)

	if _, err := shadowService.Schedule(context.Background(), &schedulerv1.ScheduleRequest{Hint: resolvedHint(32, 8)}); err != nil {
		t.Fatalf("shadow must keep admitting the over-ceiling create, got %v", err)
	}
}

// The memory mode decides the MEMORY ceiling only: a CPU-hot owner whose
// memory fits still resumes. "on" defers the same resume on the CPU backstop,
// which is the non-memory deferral that made the 06/11/2026 revert necessary.
func TestMemoryAdmissionLeavesCPUObserved(t *testing.T) {
	newLimit := func(mode string) *config.NodeResourceLimit {
		return &config.NodeResourceLimit{
			MaxMemoryAllocatedPercent: uint32Ptr(80),
			MaxCPUUsedPercent:         uint32Ptr(85),
			ShapeAdmission:            strPtr(mode),
		}
	}

	t.Run("memory admits a CPU-hot owner that fits the memory ceiling", func(t *testing.T) {
		service, _ := newResumeService(t, twoNodesCapacity(), newLimit(config.ShapeAdmissionMemory))
		heartbeatWithPausedCPU(t, service, 50, 16, 96)

		resp, err := service.ScheduleResume(context.Background(), &schedulerv1.ScheduleResumeRequest{SandboxId: "sbx-1"})
		if err != nil {
			t.Fatalf("schedule resume failed: %v", err)
		}
		if !resp.GetAdmitted() || resp.GetNode().GetNodeId() != "owner" {
			t.Fatalf("memory mode must admit a CPU-hot owner that fits the memory ceiling, got %+v", resp)
		}
	})

	t.Run("on defers the same resume on the CPU backstop", func(t *testing.T) {
		service, _ := newResumeService(t, twoNodesCapacity(), newLimit(config.ShapeAdmissionOn))
		heartbeatWithPausedCPU(t, service, 50, 16, 96)

		resp, err := service.ScheduleResume(context.Background(), &schedulerv1.ScheduleResumeRequest{SandboxId: "sbx-1"})
		if err != nil {
			t.Fatalf("schedule resume failed: %v", err)
		}
		if resp.GetAdmitted() {
			t.Fatalf("on must defer a CPU-hot owner, got %+v", resp)
		}
		if got := resp.GetReason(); got != ReasonCPU {
			t.Fatalf("deferral reason = %q, want %q", got, ReasonCPU)
		}
	})
}

// A paused shape the scheduler cannot resolve is a named deferral, never an
// empty refusal: the caller must be able to read WHY the resume did not fit.
func TestMemoryAdmissionUnknownPausedShapeDefersNamed(t *testing.T) {
	service, _ := newResumeService(t, twoNodesCapacity(), memoryCeilingResumeLimit())
	// The binding exists, the sandbox is reported, but neither the heartbeat nor
	// the gateway carries its shape.
	heartbeatSnapshot(t, service, "owner", &schedulerv1.NodeSnapshot{
		MemoryTotalBytes:     100 * gib,
		AllocatedMemoryBytes: 50 * gib,
		MemoryUsedBytes:      50 * gib,
		CpuCount:             16,
	}, []string{"sbx-1"}, nil)

	resp, err := service.ScheduleResume(context.Background(), &schedulerv1.ScheduleResumeRequest{SandboxId: "sbx-1"})
	if err != nil {
		t.Fatalf("schedule resume failed: %v", err)
	}
	if resp.GetAdmitted() {
		t.Fatalf("a resume with an unknown paused shape must be deferred, got %+v", resp)
	}
	if got := resp.GetReason(); got != reasonUnknownPausedShape {
		t.Fatalf("deferral reason = %q, want %q", got, reasonUnknownPausedShape)
	}
}
