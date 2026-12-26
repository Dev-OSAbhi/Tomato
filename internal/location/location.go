package location

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const redisGeoKey = "riders:geo"

// UpdateInput defines the payload for POST /api/riders/:id/location.
type UpdateInput struct {
	Lat       float64    `json:"lat"`
	Lng       float64    `json:"lng"`
	SpeedMps  float64    `json:"speed_mps,omitempty"`
	Heading   float64    `json:"heading,omitempty"`
	Timestamp *time.Time `json:"timestamp,omitempty"`
}

// UpdateResult summarizes the ingested location ping.
type UpdateResult struct {
	RiderID    string    `json:"rider_id"`
	Accepted   bool      `json:"accepted"`
	Reason     string    `json:"reason,omitempty"`
	IsOnline   bool      `json:"is_online"`
	Lat        float64   `json:"lat"`
	Lng        float64   `json:"lng"`
	LastSeenAt time.Time `json:"last_seen_at"`
}

// CandidateRider represents an available rider near a restaurant.
type CandidateRider struct {
	RiderID      string
	Lat          float64
	Lng          float64
	SpeedMps     float64
	DistanceKm   float64
	Capacity     int
	ActiveClaims int
	Batched      bool
}

// Store manages high-frequency rider GPS pings, Redis GEO cache, and 60s offline detection.
type Store struct {
	pool         *pgxpool.Pool
	rdb          *redis.Client
	offlineAfter time.Duration
	publisher    orders.EventPublisher

	mu    sync.RWMutex
	cache map[string]domain.RiderLocationSnapshot
}

// NewStore creates a rider location store (with optional Redis client).
func NewStore(pool *pgxpool.Pool, rdb *redis.Client, offlineAfter time.Duration, publisher orders.EventPublisher) *Store {
	return &Store{
		pool:         pool,
		rdb:          rdb,
		offlineAfter: offlineAfter,
		publisher:    publisher,
		cache:        make(map[string]domain.RiderLocationSnapshot),
	}
}

// SetPublisher sets or updates the realtime event publisher.
func (s *Store) SetPublisher(pub orders.EventPublisher) {
	s.publisher = pub
}

// UpdateLocation ingests a rider GPS ping, rejects out-of-order samples, updates Redis GEO + DB, and emits live ETA updates.
func (s *Store) UpdateLocation(ctx context.Context, riderID string, in UpdateInput) (*UpdateResult, *domain.AppError) {
	if _, err := uuid.Parse(riderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid rider id")
	}
	if !domain.ValidCoordinates(in.Lat, in.Lng) {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid lat/lng coordinates")
	}

	now := time.Now().UTC()
	sampleAt := now
	if in.Timestamp != nil && !in.Timestamp.IsZero() {
		ts := in.Timestamp.UTC()
		if ts.After(now.Add(30 * time.Second)) {
			ts = now
		}
		sampleAt = ts
	}

	speed := in.SpeedMps
	if speed <= 0 || speed > 30 {
		speed = 6.1
	}

	// Fast in-memory check for out-of-order samples before touching DB.
	s.mu.RLock()
	prev, hasPrev := s.cache[riderID]
	s.mu.RUnlock()
	if hasPrev && sampleAt.Before(prev.AsOf) {
		return &UpdateResult{
			RiderID:    riderID,
			Accepted:   false,
			Reason:     "stale_out_of_order_sample",
			IsOnline:   now.Sub(prev.AsOf) <= s.offlineAfter,
			Lat:        prev.Lat,
			Lng:        prev.Lng,
			LastSeenAt: prev.AsOf,
		}, nil
	}

	isOnline := now.Sub(sampleAt) <= s.offlineAfter

	// Verify rider exists only if not already cached; rider_locations is separate from riders capacity rows.
	var updated bool
	err := s.pool.QueryRow(ctx, `
		INSERT INTO rider_locations (rider_id, lat, lng, speed_mps, heading, sample_at, last_seen_at, is_online, updated_at)
		SELECT $1::uuid, $2, $3, $4, $5, $6, $6, $7, $8
		WHERE EXISTS (SELECT 1 FROM riders WHERE id = $1::uuid)
		ON CONFLICT (rider_id) DO UPDATE
		SET lat = EXCLUDED.lat,
		    lng = EXCLUDED.lng,
		    speed_mps = EXCLUDED.speed_mps,
		    heading = EXCLUDED.heading,
		    sample_at = EXCLUDED.sample_at,
		    last_seen_at = EXCLUDED.last_seen_at,
		    is_online = EXCLUDED.is_online,
		    updated_at = EXCLUDED.updated_at
		WHERE rider_locations.sample_at <= EXCLUDED.sample_at
		RETURNING TRUE
	`, riderID, in.Lat, in.Lng, speed, in.Heading, sampleAt, isOnline, now).Scan(&updated)

	if errors.Is(err, pgx.ErrNoRows) {
		// Either rider doesn't exist or DB already had a newer sample_at.
		var exists bool
		_ = s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM riders WHERE id = $1)`, riderID).Scan(&exists)
		if !exists {
			return nil, domain.NewAppError(404, "RIDER_NOT_FOUND", "rider not found")
		}
		return &UpdateResult{
			RiderID:    riderID,
			Accepted:   false,
			Reason:     "stale_out_of_order_sample",
			IsOnline:   isOnline,
			Lat:        prev.Lat,
			Lng:        prev.Lng,
			LastSeenAt: sampleAt,
		}, nil
	} else if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to persist rider location")
	}

	s.mu.Lock()
	s.cache[riderID] = domain.RiderLocationSnapshot{
		Lat:      in.Lat,
		Lng:      in.Lng,
		SpeedMps: speed,
		Heading:  in.Heading,
		AsOf:     sampleAt,
	}
	s.mu.Unlock()

	if s.rdb != nil {
		pipe := s.rdb.Pipeline()
		if isOnline {
			pipe.GeoAdd(ctx, redisGeoKey, &redis.GeoLocation{
				Name:      riderID,
				Longitude: in.Lng,
				Latitude:  in.Lat,
			})
		} else {
			pipe.ZRem(ctx, redisGeoKey, riderID)
		}
		pipe.HSet(ctx, "rider:loc:"+riderID, map[string]any{
			"lat":          in.Lat,
			"lng":          in.Lng,
			"speed_mps":    speed,
			"heading":      in.Heading,
			"last_seen_at": sampleAt.Format(time.RFC3339Nano),
		})
		pipe.Expire(ctx, "rider:loc:"+riderID, 5*time.Minute)
		_, _ = pipe.Exec(ctx)
	}

	// Emit live tracking & ETA updates for active orders assigned to this rider.
	if s.publisher != nil {
		s.notifyActiveOrders(ctx, riderID, in.Lat, in.Lng, speed, in.Heading, sampleAt, isOnline)
	}

	return &UpdateResult{
		RiderID:    riderID,
		Accepted:   true,
		IsOnline:   isOnline,
		Lat:        in.Lat,
		Lng:        in.Lng,
		LastSeenAt: sampleAt,
	}, nil
}

func (s *Store) notifyActiveOrders(
	ctx context.Context,
	riderID string,
	lat, lng, speed, heading float64,
	sampleAt time.Time,
	isOnline bool,
) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.id::text, o.status, o.version, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.rider_id = $1 AND o.status IN ('READY', 'PICKED_UP')
	`, riderID)
	if err != nil {
		return
	}
	defer rows.Close()

	for rows.Next() {
		var orderID, status string
		var version int64
		var restLat, restLng, dropLat, dropLng float64
		if err := rows.Scan(&orderID, &status, &version, &restLat, &restLng, &dropLat, &dropLng); err != nil {
			continue
		}

		var etaPtr *int
		etaQuality := "STALE_SIGNAL"
		if isOnline {
			eta := orders.ComputeOrderETA(domain.OrderStatus(status), restLat, restLng, dropLat, dropLng, lat, lng, speed)
			etaPtr = &eta
			etaQuality = "LIVE"
			_, _ = s.pool.Exec(ctx,
				`UPDATE orders SET current_eta_seconds = $2, eta_quality = 'LIVE' WHERE id = $1`,
				orderID, eta,
			)
		}

		s.publisher.PublishOrderEvent(orderID, version, "rider_location", map[string]any{
			"order_id":     orderID,
			"status":       status,
			"version":      version,
			"rider_id":     riderID,
			"rider_online": isOnline,
			"rider_location": domain.RiderLocationSnapshot{
				Lat:      lat,
				Lng:      lng,
				SpeedMps: speed,
				Heading:  heading,
				AsOf:     sampleAt,
			},
			"eta_seconds": etaPtr,
			"eta_quality": etaQuality,
			"as_of":       time.Now().UTC(),
		})
	}
}

// GetRiderLocation implements orders.LocationLookup.
func (s *Store) GetRiderLocation(ctx context.Context, riderID string) (*domain.RiderLocationSnapshot, bool, error) {
	var lat, lng, speed, heading float64
	var lastSeen time.Time
	var isOnline bool
	err := s.pool.QueryRow(ctx, `
		SELECT lat, lng, speed_mps, heading, last_seen_at, is_online
		FROM rider_locations WHERE rider_id = $1
	`, riderID).Scan(&lat, &lng, &speed, &heading, &lastSeen, &isOnline)
	if err != nil {
		return nil, false, err
	}
	fresh := isOnline && time.Since(lastSeen) <= s.offlineAfter
	return &domain.RiderLocationSnapshot{
		Lat:      lat,
		Lng:      lng,
		SpeedMps: speed,
		Heading:  heading,
		AsOf:     lastSeen,
	}, fresh, nil
}

// SweepOfflineRiders marks riders silent for > offlineAfter as offline and notifies active tracking streams.
func (s *Store) SweepOfflineRiders(ctx context.Context) (int, error) {
	cutoff := time.Now().UTC().Add(-s.offlineAfter)
	rows, err := s.pool.Query(ctx, `
		UPDATE rider_locations
		SET is_online = FALSE, updated_at = NOW()
		WHERE is_online = TRUE AND last_seen_at < $1
		RETURNING rider_id::text, lat, lng, last_seen_at
	`, cutoff)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	type offlineInfo struct {
		riderID  string
		lat, lng float64
		lastSeen time.Time
	}
	var gone []offlineInfo
	for rows.Next() {
		var info offlineInfo
		if err := rows.Scan(&info.riderID, &info.lat, &info.lng, &info.lastSeen); err == nil {
			gone = append(gone, info)
		}
	}

	if len(gone) == 0 {
		return 0, nil
	}

	if s.rdb != nil {
		members := make([]any, 0, len(gone))
		for _, g := range gone {
			members = append(members, g.riderID)
		}
		_ = s.rdb.ZRem(ctx, redisGeoKey, members...).Err()
	}

	if s.publisher != nil {
		for _, g := range gone {
			s.notifyActiveOrders(ctx, g.riderID, g.lat, g.lng, 6.1, 0, g.lastSeen, false)
		}
	}

	return len(gone), nil
}

// RunOfflineSweeper runs periodic offline detection until ctx is cancelled.
func (s *Store) RunOfflineSweeper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = s.SweepOfflineRiders(ctx)
		}
	}
}

// FindNearestCandidates finds fresh, online riders within radiusKm using Redis GEO (when available) or indexed PG spatial query.
func (s *Store) FindNearestCandidates(
	ctx context.Context,
	restaurantID string,
	restLat, restLng float64,
	dropLat, dropLng float64,
	radiusKm float64,
	batchingEnabled bool,
	maxDetourSec int,
	excludedRiderIDs map[string]struct{},
) ([]CandidateRider, error) {
	cutoff := time.Now().UTC().Add(-s.offlineAfter)

	// Bounding box prefilter for PostgreSQL composite (lat, lng) index
	latDelta := radiusKm / 111.0
	cosLat := math.Cos(restLat * math.Pi / 180.0)
	if math.Abs(cosLat) < 0.1 {
		cosLat = 0.1
	}
	lngDelta := radiusKm / (111.0 * math.Abs(cosLat))

	// Optional Redis GEO fast pre-filter if Redis is configured.
	var redisIDs []string
	if s.rdb != nil {
		locs, err := s.rdb.GeoSearch(ctx, redisGeoKey, &redis.GeoSearchQuery{
			Longitude:  restLng,
			Latitude:   restLat,
			Radius:     radiusKm,
			RadiusUnit: "km",
			Sort:       "ASC",
			Count:      50,
		}).Result()
		if err == nil && len(locs) > 0 {
			redisIDs = locs
		}
	}

	_ = redisIDs // Authoritative slot availability & freshness are always verified against PostgreSQL.

	rows, err := s.pool.Query(ctx, `
		SELECT
			r.id::text,
			rl.lat,
			rl.lng,
			rl.speed_mps,
			r.capacity,
			COALESCE((
				SELECT COUNT(*)
				FROM dispatch_claims dc
				WHERE dc.rider_id = r.id
				  AND dc.status IN ('OFFERED', 'ACCEPTED')
			), 0) AS active_claims
		FROM rider_locations rl
		JOIN riders r ON r.id = rl.rider_id
		WHERE rl.is_online = TRUE
		  AND rl.last_seen_at >= $1
		  AND rl.lat BETWEEN $2 AND $3
		  AND rl.lng BETWEEN $4 AND $5
	`, cutoff, restLat-latDelta, restLat+latDelta, restLng-lngDelta, restLng+lngDelta)
	if err != nil {
		return nil, fmt.Errorf("query candidate riders: %w", err)
	}
	defer rows.Close()

	var candidates []CandidateRider
	for rows.Next() {
		var c CandidateRider
		if err := rows.Scan(&c.RiderID, &c.Lat, &c.Lng, &c.SpeedMps, &c.Capacity, &c.ActiveClaims); err != nil {
			continue
		}
		if _, skip := excludedRiderIDs[c.RiderID]; skip {
			continue
		}
		if c.ActiveClaims >= c.Capacity {
			continue
		}
		dist := domain.HaversineKm(c.Lat, c.Lng, restLat, restLng)
		if dist > radiusKm {
			continue
		}
		c.DistanceKm = dist

		if c.ActiveClaims > 0 {
			if !batchingEnabled {
				continue
			}
			// Bonus: allow 2-order batching from the SAME restaurant when pickup is still open
			// and adding this stop adds <= maxDetourSec (3 min) to either customer.
			okBatch := s.canBatchWithRider(ctx, c.RiderID, restaurantID, restLat, restLng, dropLat, dropLng, c.Lat, c.Lng, c.SpeedMps, maxDetourSec)
			if !okBatch {
				continue
			}
			c.Batched = true
		}

		candidates = append(candidates, c)
	}

	sort.Slice(candidates, func(i, j int) bool {
		// Prefer completely idle riders (ActiveClaims == 0) over busy riders unless batching at same spot,
		// and sort nearest distance first within each tier.
		if (candidates[i].ActiveClaims == 0) != (candidates[j].ActiveClaims == 0) {
			return candidates[i].ActiveClaims == 0
		}
		return candidates[i].DistanceKm < candidates[j].DistanceKm
	})

	return candidates, nil
}

func (s *Store) canBatchWithRider(
	ctx context.Context,
	riderID, restaurantID string,
	restLat, restLng, newDropLat, newDropLng, riderLat, riderLng, speedMps float64,
	maxDetourSec int,
) bool {
	if speedMps < 3.0 {
		speedMps = 6.1
	}
	var existingRestID string
	var existingDropLat, existingDropLng float64
	var existingStatus string
	var activeCount int

	rows, err := s.pool.Query(ctx, `
		SELECT o.restaurant_id::text, o.status, o.dropoff_lat, o.dropoff_lng
		FROM dispatch_claims dc
		JOIN orders o ON o.id = dc.order_id
		WHERE dc.rider_id = $1 AND dc.status IN ('OFFERED', 'ACCEPTED')
	`, riderID)
	if err != nil {
		return false
	}
	defer rows.Close()

	for rows.Next() {
		activeCount++
		if err := rows.Scan(&existingRestID, &existingStatus, &existingDropLat, &existingDropLng); err != nil {
			return false
		}
	}
	if activeCount != 1 {
		return false
	}
	// Must be same restaurant and pickup still open (status READY or ACCEPTED, not PICKED_UP).
	if existingRestID != restaurantID || (existingStatus != string(domain.StatusReady) && existingStatus != string(domain.StatusAccepted)) {
		return false
	}

	// Estimate added detour time between the two dropoffs.
	dRestToA := domain.HaversineKm(restLat, restLng, existingDropLat, existingDropLng)
	dRestToB := domain.HaversineKm(restLat, restLng, newDropLat, newDropLng)
	dAToB := domain.HaversineKm(existingDropLat, existingDropLng, newDropLat, newDropLng)

	const roadFactor = 1.3
	// Route Option 1: Rest -> A -> B (added time for B beyond direct Rest->B)
	addedForB := ((dRestToA + dAToB - dRestToB) * 1000.0 * roadFactor) / speedMps
	// Route Option 2: Rest -> B -> A (added time for A beyond direct Rest->A)
	addedForA := ((dRestToB + dAToB - dRestToA) * 1000.0 * roadFactor) / speedMps

	minAdded := math.Min(addedForA, addedForB)
	_ = riderLat
	_ = riderLng
	return minAdded <= float64(maxDetourSec)
}
