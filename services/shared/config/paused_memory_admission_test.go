package config

import "testing"

// The paused share is a fraction of the paused reservation: above 100 it would
// count more paused memory than exists, so the config refuses it by name.
func TestPausedMemoryAdmissionPercentValidateNamesTheField(t *testing.T) {
	err := (&NodeResourceLimit{PausedMemoryAdmissionPercent: uint32Ref(101)}).Validate()
	if err == nil {
		t.Fatal("expected paused_memory_admission_percent 101 to be rejected")
	}
	want := "scheduler.node_resource_limit.paused_memory_admission_percent must be at most 100, got 101"
	if err.Error() != want {
		t.Fatalf("expected %q, got %q", want, err.Error())
	}
	for _, percent := range []uint32{0, 25, 100} {
		if err := (&NodeResourceLimit{PausedMemoryAdmissionPercent: uint32Ref(percent)}).Validate(); err != nil {
			t.Fatalf("paused_memory_admission_percent %d should validate: %v", percent, err)
		}
	}
}

func TestResolvedPausedMemoryAdmissionPercentDefaultsToAll(t *testing.T) {
	var nilLimit *NodeResourceLimit
	if got := nilLimit.ResolvedPausedMemoryAdmissionPercent(); got != 100 {
		t.Fatalf("nil limit: expected 100, got %d", got)
	}
	if got := (&NodeResourceLimit{}).ResolvedPausedMemoryAdmissionPercent(); got != 100 {
		t.Fatalf("absent key: expected 100, got %d", got)
	}
	if got := (&NodeResourceLimit{PausedMemoryAdmissionPercent: uint32Ref(25)}).ResolvedPausedMemoryAdmissionPercent(); got != 25 {
		t.Fatalf("expected 25, got %d", got)
	}
}
