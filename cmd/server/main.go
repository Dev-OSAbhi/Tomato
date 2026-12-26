package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/api"
	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/config"
	"github.com/Dev-OSAbhi/Tomato/internal/db"
	"github.com/Dev-OSAbhi/Tomato/internal/dispatch"
	"github.com/Dev-OSAbhi/Tomato/internal/location"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/Dev-OSAbhi/Tomato/internal/support"
	"github.com/Dev-OSAbhi/Tomato/internal/tracking"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := config.Load()
	if len(cfg.JWTSecret) < 32 || cfg.PaymentWebhookSecret == "" {
		log.Fatal("set JWT_SECRET to at least 32 bytes and configure PAYMENT_WEBHOOK_SECRET")
	}
	if !cfg.EvalEnabled && cfg.PaymentWebhookSecret == "whsec_aiopen_r2_test" {
		log.Fatal("configure a private PAYMENT_WEBHOOK_SECRET outside evaluation mode")
	}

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
		opts, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			log.Printf("warning: invalid REDIS_URL (%v); falling back to PostgreSQL location store", err)
		} else {
			client := redis.NewClient(opts)
			if pingErr := client.Ping(ctx).Err(); pingErr != nil {
				log.Printf("warning: redis ping failed (%v); falling back to PostgreSQL location store", pingErr)
				_ = client.Close()
			} else {
				rdb = client
				defer func() { _ = rdb.Close() }()
			}
		}
	}

	hub := tracking.NewHub()
	authSvc := auth.NewService(pool, cfg.JWTSecret)
	locStore := location.NewStore(pool, rdb, cfg.RiderOfflineAfter, hub)
	ordersSvc := orders.NewService(pool, cfg.PaymentWebhookSecret, cfg.WebhookTolerance, cfg.RiderOfflineAfter)
	dispatchSvc := dispatch.NewService(pool, cfg, locStore, hub)
	ordersSvc.SetHooks(hub, dispatchSvc, locStore, dispatchSvc)
	supportSvc := support.NewService(pool, cfg, ordersSvc, dispatchSvc)
	limiter := api.NewRateLimiter(cfg.RateLimitEnabled)

	if cfg.RunEmbeddedWorker {
		go dispatchSvc.Run(ctx)
		go locStore.RunOfflineSweeper(ctx, 5*time.Second)
	}

	router := api.NewRouter(api.Dependencies{
		Config:    cfg,
		Pool:      pool,
		Redis:     rdb,
		Auth:      authSvc,
		Orders:    ordersSvc,
		Locations: locStore,
		Dispatch:  dispatchSvc,
		Tracking:  hub,
		Support:   supportSvc,
		Limiter:   limiter,
	})

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("tomato-server listening on :%s (eval=%v, embedded_worker=%v)", cfg.Port, cfg.EvalEnabled, cfg.RunEmbeddedWorker)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down tomato-server gracefully...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}
