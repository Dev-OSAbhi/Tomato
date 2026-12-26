package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/config"
	"github.com/Dev-OSAbhi/Tomato/internal/db"
	"github.com/Dev-OSAbhi/Tomato/internal/dispatch"
	"github.com/Dev-OSAbhi/Tomato/internal/location"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("database connection failed: %v", err)
	}
	defer pool.Close()

	if err := db.Migrate(ctx, pool); err != nil {
		log.Fatalf("database migration failed: %v", err)
	}

	var rdb *redis.Client
	if cfg.RedisURL != "" {
		if opts, err := redis.ParseURL(cfg.RedisURL); err == nil {
			client := redis.NewClient(opts)
			if client.Ping(ctx).Err() == nil {
				rdb = client
				defer func() { _ = rdb.Close() }()
			}
		}
	}

	locStore := location.NewStore(pool, rdb, cfg.RiderOfflineAfter, nil)
	dispatchSvc := dispatch.NewService(pool, cfg, locStore, nil)

	log.Printf("tomato-worker started (workers=%d, radius_km=%.1f, offer_timeout=%s)", cfg.DispatchWorkers, cfg.DispatchRadiusKm, cfg.OfferTimeout)
	go locStore.RunOfflineSweeper(ctx, 5*time.Second)
	dispatchSvc.Run(ctx)
}
