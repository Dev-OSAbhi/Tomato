package dispatch_test

import (
	"testing"

	"github.com/Dev-OSAbhi/Tomato/internal/dispatch"
)

func TestComputeSurgeMultiplier(t *testing.T) {
	if m := dispatch.ComputeSurgeMultiplier(5, 10); m != 1.0 {
		t.Fatalf("expected 1.0 when supply >= demand, got %v", m)
	}
	if m := dispatch.ComputeSurgeMultiplier(12, 8); m != 1.25 {
		t.Fatalf("expected 1.25 for moderate demand, got %v", m)
	}
	if m := dispatch.ComputeSurgeMultiplier(25, 10); m != 1.5 {
		t.Fatalf("expected 1.5 for high demand, got %v", m)
	}
	if m := dispatch.ComputeSurgeMultiplier(40, 10); m != 2.0 {
		t.Fatalf("expected 2.0 for extreme demand, got %v", m)
	}
}
