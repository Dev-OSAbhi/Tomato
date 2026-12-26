package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	Port                  string
	DatabaseURL           string
	RedisURL              string
	JWTSecret             string
	PaymentWebhookSecret  string
	EvalEnabled           bool
	DispatchWorkers       int
	DispatchPollInterval  time.Duration
	OfferTimeout          time.Duration
	RiderOfflineAfter     time.Duration
	DispatchRadiusKm      float64
	BatchingEnabled       bool
	BatchMaxDetourSeconds int
	SurgeEnabled          bool
	RateLimitEnabled      bool
	RunEmbeddedWorker     bool
	LLMAPIKey             string
	LLMBaseURL            string
	LLMModel              string
	WebhookTolerance      time.Duration
}

// Load reads configuration from environment variables with sensible defaults.
func Load() Config {
	return Config{
		Port:                  getEnv("PORT", "8080"),
		DatabaseURL:           getEnv("DATABASE_URL", "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"),
		RedisURL:              getEnv("REDIS_URL", ""),
		JWTSecret:             getEnv("JWT_SECRET", "tomato-dev-jwt-secret-change-in-prod"),
		PaymentWebhookSecret:  getEnv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
		EvalEnabled:           getBool("EVAL_ENABLED", true),
		DispatchWorkers:       getInt("DISPATCH_WORKERS", 4),
		DispatchPollInterval:  time.Duration(getInt("DISPATCH_POLL_INTERVAL_MS", 200)) * time.Millisecond,
		OfferTimeout:          time.Duration(getInt("OFFER_TIMEOUT_SECONDS", 30)) * time.Second,
		RiderOfflineAfter:     time.Duration(getInt("RIDER_OFFLINE_SECONDS", 60)) * time.Second,
		DispatchRadiusKm:      getFloat("DISPATCH_RADIUS_KM", 5.0),
		BatchingEnabled:       getBool("BATCHING_ENABLED", true),
		BatchMaxDetourSeconds: getInt("BATCH_MAX_DETOUR_SECONDS", 180),
		SurgeEnabled:          getBool("SURGE_ENABLED", true),
		RateLimitEnabled:      getBool("RATE_LIMIT_ENABLED", true),
		RunEmbeddedWorker:     getBool("RUN_EMBEDDED_WORKER", true),
		LLMAPIKey:             firstNonEmpty(os.Getenv("OPENAI_API_KEY"), os.Getenv("LLM_API_KEY")),
		LLMBaseURL:            getEnv("LLM_BASE_URL", "https://api.openai.com/v1"),
		LLMModel:              getEnv("LLM_MODEL", "gpt-4o-mini"),
		WebhookTolerance:      time.Duration(getInt("WEBHOOK_TOLERANCE_SECONDS", 300)) * time.Second,
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func getInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func getFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return f
}
