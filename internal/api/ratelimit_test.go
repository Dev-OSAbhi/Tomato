package api_test

import (
	"testing"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/api"
)

func TestRateLimiterTokenBucket(t *testing.T) {
	rl := api.NewRateLimiter(true)
	rl.SetRule("test_cat", api.RateLimitRule{RatePerSec: 1, Burst: 2})

	now := time.Now()
	if ok, _, rem, _ := rl.Allow("test_cat", "actor-1", now); !ok || rem != 1 {
		t.Fatalf("expected first request allowed with rem=1, got ok=%v rem=%d", ok, rem)
	}
	if ok, _, rem, _ := rl.Allow("test_cat", "actor-1", now); !ok || rem != 0 {
		t.Fatalf("expected second request allowed with rem=0, got ok=%v rem=%d", ok, rem)
	}
	if ok, _, _, retryAfter := rl.Allow("test_cat", "actor-1", now); ok || retryAfter < 1 {
		t.Fatalf("expected third request blocked, got ok=%v retryAfter=%d", ok, retryAfter)
	}
	// Separate actor has independent bucket
	if ok, _, _, _ := rl.Allow("test_cat", "actor-2", now); !ok {
		t.Fatal("expected actor-2 to have independent quota")
	}
	// Refill after 1.1s
	if ok, _, _, _ := rl.Allow("test_cat", "actor-1", now.Add(1100*time.Millisecond)); !ok {
		t.Fatal("expected actor-1 refilled after 1.1s")
	}
}
