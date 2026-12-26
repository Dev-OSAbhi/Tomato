package location_test

import (
	"testing"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
)

func TestHaversineRadiusAccuracy(t *testing.T) {
	// ~1.11 km per 0.01 deg latitude
	d := domain.HaversineKm(12.9716, 77.5946, 12.9816, 77.5946)
	if d < 1.0 || d > 1.25 {
		t.Fatalf("expected ~1.11km, got %f", d)
	}
	// ~11 km -> outside 5 km dispatch radius
	far := domain.HaversineKm(12.9716, 77.5946, 13.0716, 77.5946)
	if far <= 5.0 {
		t.Fatalf("expected > 5km, got %f", far)
	}
}
