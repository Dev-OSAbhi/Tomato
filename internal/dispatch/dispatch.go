package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/config"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/location"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// OfferSummary matches the exact test hook item shape for GET /api/riders/:id/offers.
type OfferSummary struct {
	OfferID      string    `json:"offer_id"`
	OrderID      string    `json:"order_id"`
	RestaurantID string    `json:"restaurant_id"`
	ExpiresAt    time.Time `json:"expires_at"`
	DistanceKm   float64   `json:"distance_km"`
	Batched      bool      `json:"batched"`
}

// AcceptResult is returned when a rider accepts an offer.
type AcceptResult struct {
	OfferID    string     `json:"offer_id"`
	OrderID    string     `json:"order_id"`
	RiderID    string     `json:"rider_id"`
	SlotIndex  int        `json:"slot_index"`
	Batched    bool       `json:"batched"`
	Status     string     `json:"status"`
	ETASeconds *int       `json:"eta_seconds,omitempty"`
	AcceptedAt *time.Time `json:"accepted_at,omitempty"`
}

// SurgeSnapshot describes local demand-to-supply pressure and surge multiplier.
type SurgeSnapshot struct {
	ActiveDemand    int     `json:"active_demand"`
	AvailableSupply int     `json:"available_supply"`
	Ratio           float64 `json:"demand_supply_ratio"`
	Multiplier      float64 `json:"surge_multiplier"`
}

// Service implements asynchronous dispatch, offer lifecycle, capacity locking, batching, and surge awareness.
type Service struct {
	pool      *pgxpool.Pool
	cfg       config.Config
	locations *location.Store
	publisher orders.EventPublisher
	wakeupCh  chan struct{}
	workerID  string
}

// NewService creates a dispatch Service.
func NewService(pool *pgxpool.Pool, cfg config.Config, locs *location.Store, pub orders.EventPublisher) *Service {
	return &Service{
		pool:      pool,
		cfg:       cfg,
		locations: locs,
		publisher: pub,
		wakeupCh:  make(chan struct{}, 16),
		workerID:  "worker-" + uuid.NewString()[:8],
	}
}

// Wakeup nudges worker goroutines immediately when a new dispatch job is committed.
func (s *Service) Wakeup() {
	select {
	case s.wakeupCh <- struct{}{}:
	default:
	}
}

// Run starts N concurrent dispatch workers, a PG LISTEN wakeup listener, and the expiry/repair reaper.
func (s *Service) Run(ctx context.Context) {
	workers := s.cfg.DispatchWorkers
	if workers < 1 {
		workers = 1
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s.runWorkerLoop(ctx, fmt.Sprintf("%s-%d", s.workerID, idx))
		}(i)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.runReaperLoop(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.runPgListenLoop(ctx)
	}()

	wg.Wait()
}

func (s *Service) runPgListenLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		_, err = conn.Exec(ctx, "LISTEN dispatch_wakeup")
		if err != nil {
			conn.Release()
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		for {
			_, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				break
			}
			s.Wakeup()
		}
		conn.Release()
	}
}

func (s *Service) runWorkerLoop(ctx context.Context, workerName string) {
	poll := s.cfg.DispatchPollInterval
	if poll <= 0 {
		poll = 200 * time.Millisecond
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		processed := s.ProcessDueJobs(ctx, workerName, 10)
		if processed > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wakeupCh:
		case <-ticker.C:
		}
	}
}

func (s *Service) runReaperLoop(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = s.SweepExpiredOffersAndRepair(ctx)
		}
	}
}

type dueJob struct {
	ID         string
	OrderID    string
	Attempts   int
	Generation int
}

// ProcessDueJobs claims and processes up to limit due dispatch jobs using FOR UPDATE SKIP LOCKED.
func (s *Service) ProcessDueJobs(ctx context.Context, workerName string, limit int) int {
	if limit <= 0 {
		limit = 10
	}
	rows, err := s.pool.Query(ctx, `
		UPDATE dispatch_jobs
		SET locked_until = NOW() + INTERVAL '10 seconds',
		    locked_by = $1,
		    updated_at = NOW()
		WHERE id IN (
			SELECT id
			FROM dispatch_jobs
			WHERE status = 'PENDING'
			  AND available_at <= NOW()
			  AND (locked_until IS NULL OR locked_until < NOW())
			ORDER BY priority DESC, available_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id::text, order_id::text, attempts, generation
	`, workerName, limit)
	if err != nil {
		return 0
	}

	var jobs []dueJob
	for rows.Next() {
		var j dueJob
		if err := rows.Scan(&j.ID, &j.OrderID, &j.Attempts, &j.Generation); err == nil {
			jobs = append(jobs, j)
		}
	}
	rows.Close()

	for _, j := range jobs {
		s.handleJob(ctx, j)
	}
	return len(jobs)
}

func (s *Service) handleJob(ctx context.Context, job dueJob) {
	var restID, orderStatus string
	var riderID *string
	var restLat, restLng, dropLat, dropLng float64
	err := s.pool.QueryRow(ctx, `
		SELECT o.restaurant_id::text, o.status, o.rider_id::text, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, job.OrderID).Scan(&restID, &orderStatus, &riderID, &restLat, &restLng, &dropLat, &dropLng)
	if err != nil || orderStatus != string(domain.StatusReady) || riderID != nil {
		_, _ = s.pool.Exec(ctx,
			`UPDATE dispatch_jobs SET status = 'DONE', locked_until = NULL, updated_at = NOW() WHERE id = $1`,
			job.ID,
		)
		return
	}

	// Check if a live claim already exists for this order.
	var liveStatus string
	var liveExpires time.Time
	err = s.pool.QueryRow(ctx, `
		SELECT status, expires_at
		FROM dispatch_claims
		WHERE order_id = $1 AND status IN ('OFFERED', 'ACCEPTED')
		LIMIT 1
	`, job.OrderID).Scan(&liveStatus, &liveExpires)
	if err == nil {
		if liveStatus == string(domain.ClaimAccepted) {
			_, _ = s.pool.Exec(ctx,
				`UPDATE dispatch_jobs SET status = 'DONE', locked_until = NULL, updated_at = NOW() WHERE id = $1`,
				job.ID,
			)
			return
		}
		if liveExpires.After(time.Now().UTC()) {
			_, _ = s.pool.Exec(ctx,
				`UPDATE dispatch_jobs SET available_at = $2, locked_until = NULL, updated_at = NOW() WHERE id = $1`,
				job.ID, liveExpires,
			)
			return
		}
		// Expired live claim: close it right here before re-offering.
		_, _ = s.pool.Exec(ctx,
			`UPDATE dispatch_claims SET status = 'EXPIRED', closed_at = NOW()
			 WHERE order_id = $1 AND status = 'OFFERED' AND expires_at <= NOW()`,
			job.OrderID,
		)
	}

	// Exclude riders who already timed out or rejected this order in the current pass.
	excluded := make(map[string]struct{})
	histRows, err := s.pool.Query(ctx, `
		SELECT rider_id::text
		FROM dispatch_claims
		WHERE order_id = $1 AND status IN ('EXPIRED', 'REJECTED')
	`, job.OrderID)
	if err == nil {
		for histRows.Next() {
			var rid string
			if histRows.Scan(&rid) == nil {
				excluded[rid] = struct{}{}
			}
		}
		histRows.Close()
	}

	candidates, err := s.locations.FindNearestCandidates(
		ctx,
		restID,
		restLat, restLng,
		dropLat, dropLng,
		s.cfg.DispatchRadiusKm,
		s.cfg.BatchingEnabled,
		s.cfg.BatchMaxDetourSeconds,
		excluded,
	)
	if err != nil {
		s.rescheduleJob(ctx, job, 2*time.Second, 1.0, err.Error())
		return
	}

	// If all nearby riders were already tried and rejected/timed out, allow retrying all eligible riders.
	if len(candidates) == 0 && len(excluded) > 0 {
		candidates, err = s.locations.FindNearestCandidates(
			ctx,
			restID,
			restLat, restLng,
			dropLat, dropLng,
			s.cfg.DispatchRadiusKm,
			s.cfg.BatchingEnabled,
			s.cfg.BatchMaxDetourSeconds,
			nil,
		)
		if err != nil {
			s.rescheduleJob(ctx, job, 2*time.Second, 1.0, err.Error())
			return
		}
	}

	for _, cand := range candidates {
		offerID, expiresAt, ok := s.tryOfferToRider(ctx, job, cand)
		if ok {
			if s.publisher != nil {
				s.publisher.PublishOrderEvent(job.OrderID, 0, "offer_sent", map[string]any{
					"order_id":    job.OrderID,
					"offer_id":    offerID,
					"rider_id":    cand.RiderID,
					"expires_at":  expiresAt,
					"distance_km": cand.DistanceKm,
					"batched":     cand.Batched,
					"as_of":       time.Now().UTC(),
				})
			}
			return
		}
	}

	// No available rider right now: apply surge-aware backoff and age priority to avoid starvation.
	surge := s.GetSurgeSnapshot(ctx, restLat, restLng)
	backoff := 2 * time.Second
	if s.cfg.SurgeEnabled && surge.Multiplier >= 1.5 {
		backoff = 1 * time.Second
	}
	s.rescheduleJob(ctx, job, backoff, surge.Multiplier, "no eligible rider available")
}

func (s *Service) rescheduleJob(ctx context.Context, job dueJob, backoff time.Duration, surgeMult float64, reason string) {
	priority := surgeMult*100.0 + float64(job.Attempts+1)*15.0
	_, _ = s.pool.Exec(ctx, `
		UPDATE dispatch_jobs
		SET available_at = NOW() + ($2 * INTERVAL '1 millisecond'),
		    locked_until = NULL,
		    attempts = attempts + 1,
		    priority = $3,
		    last_error = $4,
		    updated_at = NOW()
		WHERE id = $1 AND status = 'PENDING'
	`, job.ID, backoff.Milliseconds(), priority, reason)
}

func (s *Service) tryOfferToRider(ctx context.Context, job dueJob, cand location.CandidateRider) (string, time.Time, bool) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", time.Time{}, false
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Lock order, then rider in consistent order to prevent deadlocks and double offers.
	var status string
	var riderID *string
	if err := tx.QueryRow(ctx,
		`SELECT status, rider_id::text FROM orders WHERE id = $1 FOR UPDATE`,
		job.OrderID,
	).Scan(&status, &riderID); err != nil || status != string(domain.StatusReady) || riderID != nil {
		return "", time.Time{}, false
	}

	var capacity int
	if err := tx.QueryRow(ctx,
		`SELECT capacity FROM riders WHERE id = $1 FOR UPDATE`,
		cand.RiderID,
	).Scan(&capacity); err != nil || capacity < 1 {
		return "", time.Time{}, false
	}

	var hasLiveOrderClaim bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM dispatch_claims WHERE order_id = $1 AND status IN ('OFFERED', 'ACCEPTED'))`,
		job.OrderID,
	).Scan(&hasLiveOrderClaim); err != nil || hasLiveOrderClaim {
		return "", time.Time{}, false
	}

	slotRows, err := tx.Query(ctx,
		`SELECT slot_index FROM dispatch_claims WHERE rider_id = $1 AND status IN ('OFFERED', 'ACCEPTED')`,
		cand.RiderID,
	)
	if err != nil {
		return "", time.Time{}, false
	}
	occupied := make(map[int]bool)
	for slotRows.Next() {
		var idx int
		if slotRows.Scan(&idx) == nil {
			occupied[idx] = true
		}
	}
	slotRows.Close()

	freeSlot := -1
	for i := 0; i < capacity; i++ {
		if !occupied[i] {
			freeSlot = i
			break
		}
	}
	if freeSlot == -1 || len(occupied) != cand.ActiveClaims {
		return "", time.Time{}, false
	}

	offerID := uuid.NewString()
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return "", time.Time{}, false
	}
	expiresAt := now.Add(s.cfg.OfferTimeout)

	_, err = tx.Exec(ctx, `
		INSERT INTO dispatch_claims (
			id, order_id, rider_id, slot_index, status, generation, batched, distance_km, offered_at, expires_at
		) VALUES (
			$1, $2, $3, $4, 'OFFERED', $5, $6, $7, $8, $9
		)
	`, offerID, job.OrderID, cand.RiderID, freeSlot, job.Generation, cand.Batched, cand.DistanceKm, now, expiresAt)
	if err != nil {
		// Unique constraint on (order_id) or (rider_id, slot_index) safely blocks any concurrent race.
		return "", time.Time{}, false
	}

	_, err = tx.Exec(ctx, `
		UPDATE dispatch_jobs
		SET available_at = $2,
		    locked_until = NULL,
		    attempts = attempts + 1,
		    generation = generation + 1,
		    last_error = NULL,
		    updated_at = NOW()
		WHERE id = $1
	`, job.ID, expiresAt)
	if err != nil {
		return "", time.Time{}, false
	}

	if err := tx.Commit(ctx); err != nil {
		return "", time.Time{}, false
	}

	return offerID, expiresAt, true
}

// SweepExpiredOffersAndRepair expires timed-out offers, triggers re-dispatch, and repairs orphaned READY orders.
func (s *Service) SweepExpiredOffersAndRepair(ctx context.Context) (int, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE dispatch_claims
		SET status = 'EXPIRED', closed_at = NOW()
		WHERE status = 'OFFERED' AND expires_at <= NOW()
		RETURNING order_id::text
	`)
	if err != nil {
		return 0, err
	}

	var expiredOrders []string
	for rows.Next() {
		var oid string
		if rows.Scan(&oid) == nil {
			expiredOrders = append(expiredOrders, oid)
		}
	}
	rows.Close()

	if len(expiredOrders) > 0 {
		_, _ = s.pool.Exec(ctx, `
			UPDATE dispatch_jobs
			SET status = 'PENDING', available_at = NOW(), locked_until = NULL, updated_at = NOW()
			WHERE order_id = ANY($1::uuid[])
			  AND EXISTS (SELECT 1 FROM orders o WHERE o.id = dispatch_jobs.order_id AND o.status = 'READY' AND o.rider_id IS NULL)
		`, expiredOrders)
		s.Wakeup()
	}

	// Repair READY orders missing both a live claim and a runnable job (recovery from crash before enqueue).
	tag, repairErr := s.pool.Exec(ctx, `
		INSERT INTO dispatch_jobs (id, order_id, status, priority, attempts, generation, available_at)
		SELECT gen_random_uuid(), o.id, 'PENDING', 150, 0, 1, NOW()
		FROM orders o
		WHERE o.status = 'READY'
		  AND o.rider_id IS NULL
		  AND NOT EXISTS (
			SELECT 1 FROM dispatch_claims dc WHERE dc.order_id = o.id AND dc.status IN ('OFFERED', 'ACCEPTED')
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM dispatch_jobs dj WHERE dj.order_id = o.id AND dj.status = 'PENDING'
		  )
		ON CONFLICT (order_id) DO UPDATE
		SET status = 'PENDING', available_at = NOW(), locked_until = NULL, updated_at = NOW()
		WHERE dispatch_jobs.status != 'PENDING'
	`)
	if repairErr == nil && tag.RowsAffected() > 0 {
		s.Wakeup()
	}

	return len(expiredOrders), repairErr
}

// GetRiderOffers returns active (unexpired) offers for a rider, matching GET /api/riders/:id/offers.
func (s *Service) GetRiderOffers(ctx context.Context, riderID string) ([]OfferSummary, *domain.AppError) {
	if _, err := uuid.Parse(riderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid rider id")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT dc.id::text, dc.order_id::text, o.restaurant_id::text, dc.expires_at, dc.distance_km, dc.batched
		FROM dispatch_claims dc
		JOIN orders o ON o.id = dc.order_id
		WHERE dc.rider_id = $1
		  AND dc.status = 'OFFERED'
		  AND dc.expires_at > NOW()
		  AND o.status = 'READY'
		  AND o.rider_id IS NULL
		ORDER BY dc.offered_at ASC
	`, riderID)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to query rider offers")
	}
	defer rows.Close()

	offers := make([]OfferSummary, 0)
	for rows.Next() {
		var o OfferSummary
		if err := rows.Scan(&o.OfferID, &o.OrderID, &o.RestaurantID, &o.ExpiresAt, &o.DistanceKm, &o.Batched); err == nil {
			offers = append(offers, o)
		}
	}
	return offers, nil
}

// AcceptOffer atomically confirms an offer under ordered locks and rechecks the deadline against DB NOW().
func (s *Service) AcceptOffer(ctx context.Context, riderID, offerID string) (*AcceptResult, *domain.AppError) {
	if _, err := uuid.Parse(riderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid rider id")
	}
	if _, err := uuid.Parse(offerID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid offer id")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to start accept transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Read immutable ownership before locking order, rider, and claim in that order.
	var claimOrderID, claimRiderID string
	err = tx.QueryRow(ctx, `SELECT order_id::text, rider_id::text FROM dispatch_claims WHERE id = $1`, offerID).Scan(&claimOrderID, &claimRiderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.NewAppError(404, "OFFER_NOT_FOUND", "offer not found")
	} else if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to lock offer")
	}

	if claimRiderID != riderID {
		return nil, domain.NewAppError(403, "FORBIDDEN", "offer belongs to a different rider")
	}

	var orderStatus string
	var orderRiderID *string
	var version int64
	var restLat, restLng, dropLat, dropLng float64
	err = tx.QueryRow(ctx, `
		SELECT o.status, o.rider_id::text, o.version, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
		FOR UPDATE OF o
	`, claimOrderID).Scan(&orderStatus, &orderRiderID, &version, &restLat, &restLng, &dropLat, &dropLng)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to lock order")
	}

	var riderCap int
	if err := tx.QueryRow(ctx, `SELECT capacity FROM riders WHERE id = $1 FOR UPDATE`, riderID).Scan(&riderCap); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to lock rider")
	}

	var claimStatus string
	var slotIndex int
	var batched bool
	var acceptedAt *time.Time
	var expiresAt, now time.Time
	if err := tx.QueryRow(ctx, `SELECT status, slot_index, batched, accepted_at, expires_at FROM dispatch_claims WHERE id = $1 FOR UPDATE`, offerID).Scan(&claimStatus, &slotIndex, &batched, &acceptedAt, &expiresAt); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to lock offer")
	}
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to check offer deadline")
	}

	// Idempotent retry of an already confirmed acceptance returns the recorded outcome.
	if claimStatus == string(domain.ClaimAccepted) && orderRiderID != nil && *orderRiderID == riderID {
		return &AcceptResult{
			OfferID:    offerID,
			OrderID:    claimOrderID,
			RiderID:    riderID,
			SlotIndex:  slotIndex,
			Batched:    batched,
			Status:     "ACCEPTED",
			AcceptedAt: acceptedAt,
		}, nil
	}

	if claimStatus != string(domain.ClaimOffered) {
		return nil, domain.NewAppError(409, "OFFER_EXPIRED", fmt.Sprintf("offer is no longer active (status=%s)", claimStatus))
	}

	// Recheck expiration against database wall clock AFTER lock acquisition.
	if !now.Before(expiresAt) {
		_, _ = tx.Exec(ctx,
			`UPDATE dispatch_claims SET status = 'EXPIRED', closed_at = NOW() WHERE id = $1`,
			offerID,
		)
		if orderStatus == string(domain.StatusReady) && orderRiderID == nil {
			_, _ = tx.Exec(ctx,
				`UPDATE dispatch_jobs SET status = 'PENDING', available_at = NOW(), locked_until = NULL, updated_at = NOW() WHERE order_id = $1`,
				claimOrderID,
			)
		}
		_ = tx.Commit(ctx)
		s.Wakeup()
		return nil, domain.NewAppError(409, "OFFER_EXPIRED", "offer acceptance deadline has passed")
	}

	if orderStatus != string(domain.StatusReady) || orderRiderID != nil {
		_, _ = tx.Exec(ctx,
			`UPDATE dispatch_claims SET status = 'CANCELLED', closed_at = NOW() WHERE id = $1`,
			offerID,
		)
		_ = tx.Commit(ctx)
		return nil, domain.NewAppError(409, "ORDER_NOT_DISPATCHABLE", "order is no longer awaiting assignment")
	}

	var online bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM rider_locations WHERE rider_id = $1 AND is_online AND last_seen_at > $2)`, riderID, now.Add(-s.cfg.RiderOfflineAfter)).Scan(&online); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to verify rider presence")
	}
	if !online {
		return nil, domain.NewAppError(409, "RIDER_OFFLINE", "send a fresh location before accepting")
	}

	// Double-check rider capacity invariant.
	var activeOther int
	_ = tx.QueryRow(ctx,
		`SELECT COUNT(*) FROM dispatch_claims WHERE rider_id = $1 AND status IN ('OFFERED', 'ACCEPTED') AND id != $2`,
		riderID, offerID,
	).Scan(&activeOther)
	if activeOther >= riderCap {
		return nil, domain.NewAppError(409, "CAPACITY_EXCEEDED", "rider capacity is already full")
	}

	if _, err := tx.Exec(ctx,
		`UPDATE dispatch_claims SET status = 'ACCEPTED', accepted_at = $2 WHERE id = $1`,
		offerID, now,
	); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to accept claim")
	}

	var etaPtr *int
	var riderLat, riderLng, speed float64
	if locErr := tx.QueryRow(ctx, `SELECT lat, lng, speed_mps FROM rider_locations WHERE rider_id = $1`, riderID).Scan(&riderLat, &riderLng, &speed); locErr == nil {
		eta := orders.ComputeOrderETA(domain.StatusReady, restLat, restLng, dropLat, dropLng, riderLat, riderLng, speed)
		etaPtr = &eta
	}

	newVersion := version + 1
	if _, err := tx.Exec(ctx, `
		UPDATE orders
		SET rider_id = $2,
		    current_eta_seconds = COALESCE($3, current_eta_seconds),
		    eta_quality = CASE WHEN $3 IS NOT NULL THEN 'LIVE' ELSE eta_quality END,
		    version = $4,
		    updated_at = $5
		WHERE id = $1
	`, claimOrderID, riderID, etaPtr, newVersion, now); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to assign rider to order")
	}

	_, _ = tx.Exec(ctx,
		`UPDATE dispatch_jobs SET status = 'DONE', locked_until = NULL, updated_at = $2 WHERE order_id = $1`,
		claimOrderID, now,
	)

	evPayload, _ := json.Marshal(map[string]any{
		"order_id":    claimOrderID,
		"offer_id":    offerID,
		"rider_id":    riderID,
		"slot_index":  slotIndex,
		"batched":     batched,
		"eta_seconds": etaPtr,
	})
	_, _ = tx.Exec(ctx,
		`INSERT INTO order_events (event_id, order_id, order_version, event_type, payload)
		 VALUES ($1, $2, $3, 'rider.assigned', $4)`,
		uuid.NewString(), claimOrderID, newVersion, evPayload,
	)

	if err := tx.Commit(ctx); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit offer acceptance")
	}

	if s.publisher != nil {
		s.publisher.PublishOrderEvent(claimOrderID, newVersion, "status_update", map[string]any{
			"order_id":     claimOrderID,
			"status":       domain.StatusReady,
			"version":      newVersion,
			"rider_id":     riderID,
			"rider_online": true,
			"eta_seconds":  etaPtr,
			"eta_quality":  "LIVE",
			"batched":      batched,
			"as_of":        now,
		})
	}

	return &AcceptResult{
		OfferID:    offerID,
		OrderID:    claimOrderID,
		RiderID:    riderID,
		SlotIndex:  slotIndex,
		Batched:    batched,
		Status:     "ACCEPTED",
		ETASeconds: etaPtr,
		AcceptedAt: &now,
	}, nil
}

// GetSurgeMultiplier implements orders.SurgeLookup for surge-aware pricing and dispatch priority.
func (s *Service) GetSurgeMultiplier(ctx context.Context, lat, lng float64) float64 {
	if !s.cfg.SurgeEnabled {
		return 1.0
	}
	return s.GetSurgeSnapshot(ctx, lat, lng).Multiplier
}

// GetSurgeSnapshot computes local demand-to-supply ratio within ~3km of (lat, lng).
func (s *Service) GetSurgeSnapshot(ctx context.Context, lat, lng float64) SurgeSnapshot {
	const boxDeg = 0.03 // ~3.3km
	var demand int
	_ = s.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.status IN ('PLACED', 'ACCEPTED', 'READY')
		  AND o.rider_id IS NULL
		  AND r.lat BETWEEN $1 AND $2
		  AND r.lng BETWEEN $3 AND $4
	`, lat-boxDeg, lat+boxDeg, lng-boxDeg, lng+boxDeg).Scan(&demand)

	cutoff := time.Now().UTC().Add(-s.cfg.RiderOfflineAfter)
	var freeSlots int
	_ = s.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(GREATEST(r.capacity - COALESCE(c.cnt, 0), 0)), 0)
		FROM rider_locations rl
		JOIN riders r ON r.id = rl.rider_id
		LEFT JOIN (
			SELECT rider_id, COUNT(*) AS cnt
			FROM dispatch_claims
			WHERE status IN ('OFFERED', 'ACCEPTED')
			GROUP BY rider_id
		) c ON c.rider_id = r.id
		WHERE rl.is_online = TRUE
		  AND rl.last_seen_at >= $1
		  AND rl.lat BETWEEN $2 AND $3
		  AND rl.lng BETWEEN $4 AND $5
	`, cutoff, lat-boxDeg, lat+boxDeg, lng-boxDeg, lng+boxDeg).Scan(&freeSlots)

	denom := float64(freeSlots)
	if denom < 1 {
		denom = 1
	}
	ratio := float64(demand) / denom
	mult := ComputeSurgeMultiplier(demand, freeSlots)
	return SurgeSnapshot{
		ActiveDemand:    demand,
		AvailableSupply: freeSlots,
		Ratio:           math.Round(ratio*100) / 100,
		Multiplier:      mult,
	}
}

// ComputeSurgeMultiplier translates active demand and free supply slots into a surge multiplier.
func ComputeSurgeMultiplier(demand, freeSlots int) float64 {
	if demand <= 0 || demand <= freeSlots {
		return 1.0
	}
	denom := float64(freeSlots)
	if denom < 1 {
		denom = 1
	}
	ratio := float64(demand) / denom
	switch {
	case ratio >= 3.5:
		return 2.0
	case ratio >= 2.0:
		return 1.5
	case ratio > 1.0:
		return 1.25
	default:
		return 1.0
	}
}
