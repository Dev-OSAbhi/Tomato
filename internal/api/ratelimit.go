package api

import (
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/gin-gonic/gin"
)

// RateLimitRule defines a token-bucket policy for a route class.
type RateLimitRule struct {
	RatePerSec float64
	Burst      float64
}

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

// RateLimiter implements per-route-category, per-actor/IP token-bucket rate limiting.
type RateLimiter struct {
	enabled bool
	rules   map[string]RateLimitRule
	mu      sync.Mutex
	buckets map[string]*bucket
}

// NewRateLimiter constructs a RateLimiter with category-specific rules.
func NewRateLimiter(enabled bool) *RateLimiter {
	return &RateLimiter{
		enabled: enabled,
		buckets: make(map[string]*bucket),
		rules: map[string]RateLimitRule{
			"order_create":  {RatePerSec: 100, Burst: 200},
			"location_ping": {RatePerSec: 200, Burst: 400},
			"offer_poll":    {RatePerSec: 150, Burst: 300},
			"support_ask":   {RatePerSec: 20, Burst: 40},
			"eval_actors":   {RatePerSec: 20, Burst: 40},
			"tracking_sse":  {RatePerSec: 50, Burst: 100},
			"default":       {RatePerSec: 120, Burst: 240},
		},
	}
}

// SetRule overrides a category's rate limit rule (useful in tests and tuning).
func (rl *RateLimiter) SetRule(category string, rule RateLimitRule) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.rules[category] = rule
}

// Allow checks whether key may consume 1 token in the given category.
func (rl *RateLimiter) Allow(category, key string, now time.Time) (allowed bool, limit int, remaining int, retryAfterSec int) {
	if !rl.enabled {
		return true, 0, 0, 0
	}
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rule, ok := rl.rules[category]
	if !ok {
		rule = rl.rules["default"]
	}

	bKey := category + ":" + key
	b, exists := rl.buckets[bKey]
	if !exists {
		b = &bucket{tokens: rule.Burst, lastRefill: now}
		rl.buckets[bKey] = b
	} else {
		elapsed := now.Sub(b.lastRefill).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(rule.Burst, b.tokens+elapsed*rule.RatePerSec)
			b.lastRefill = now
		}
	}

	// Opportunistic bounded cleanup when bucket map grows large.
	if len(rl.buckets) > 20000 {
		cutoff := now.Add(-5 * time.Minute)
		for k, v := range rl.buckets {
			if v.lastRefill.Before(cutoff) {
				delete(rl.buckets, k)
			}
		}
	}

	limit = int(math.Round(rule.Burst))
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		remaining = int(math.Floor(b.tokens))
		return true, limit, remaining, 0
	}

	deficit := 1.0 - b.tokens
	waitSec := int(math.Ceil(deficit / rule.RatePerSec))
	if waitSec < 1 {
		waitSec = 1
	}
	return false, limit, 0, waitSec
}

// Middleware enforces the rate limit for the specified endpoint category.
func (rl *RateLimiter) Middleware(category string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !rl.enabled {
			c.Next()
			return
		}
		key := c.ClientIP()
		if actor := auth.CurrentActor(c); actor != nil {
			key = actor.ID
		}
		allowed, limit, remaining, retryAfter := rl.Allow(category, key, time.Now())
		c.Header("X-RateLimit-Limit", fmt.Sprintf("%d", limit))
		c.Header("X-RateLimit-Remaining", fmt.Sprintf("%d", remaining))
		if !allowed {
			c.Header("Retry-After", fmt.Sprintf("%d", retryAfter))
			c.AbortWithStatusJSON(http.StatusTooManyRequests, domain.ErrorResponse{
				Error: domain.APIError{
					Code:    "RATE_LIMITED",
					Message: "Too many requests; please retry after backoff",
					Details: map[string]any{
						"category":    category,
						"retry_after": retryAfter,
					},
				},
			})
			return
		}
		c.Next()
	}
}
