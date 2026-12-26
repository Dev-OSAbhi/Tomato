package orders

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EventPublisher receives committed order events for realtime SSE broadcasting.
type EventPublisher interface {
	PublishOrderEvent(orderID string, version int64, eventType string, payload map[string]any)
}

// DispatchNotifier wakes up local dispatch workers immediately on commit.
type DispatchNotifier interface {
	Wakeup()
}

// LocationLookup provides rider freshness and ETA enrichment for GetOrder.
type LocationLookup interface {
	GetRiderLocation(ctx context.Context, riderID string) (*domain.RiderLocationSnapshot, bool, error)
}

// SurgeLookup provides current demand-supply multiplier for an area.
type SurgeLookup interface {
	GetSurgeMultiplier(ctx context.Context, lat, lng float64) float64
}

// Service manages order creation, state transitions, and payment webhooks.
type Service struct {
	pool             *pgxpool.Pool
	webhookSecret    string
	webhookTolerance time.Duration
	offlineAfter     time.Duration
	publisher        EventPublisher
	dispatcher       DispatchNotifier
	locations        LocationLookup
	surge            SurgeLookup
}

// NewService creates an orders Service.
func NewService(
	pool *pgxpool.Pool,
	webhookSecret string,
	webhookTolerance time.Duration,
	offlineAfter time.Duration,
) *Service {
	return &Service{
		pool:             pool,
		webhookSecret:    webhookSecret,
		webhookTolerance: webhookTolerance,
		offlineAfter:     offlineAfter,
	}
}

// SetHooks attaches optional realtime, dispatch, location, and surge hooks.
func (s *Service) SetHooks(pub EventPublisher, disp DispatchNotifier, locs LocationLookup, surge SurgeLookup) {
	s.publisher = pub
	s.dispatcher = disp
	s.locations = locs
	s.surge = surge
}

// CreateOrderRequest defines the payload for POST /api/orders.
type CreateOrderRequest struct {
	RestaurantID     string             `json:"restaurant_id"`
	Items            []domain.OrderItem `json:"items"`
	Total            int64              `json:"total"`
	Amount           int64              `json:"amount,omitempty"`
	Dropoff          *domain.GeoPoint   `json:"dropoff"`
	DeliveryLocation *domain.GeoPoint   `json:"delivery_location,omitempty"`
	DeliveryAddress  *domain.GeoPoint   `json:"delivery_address,omitempty"`
}

// CreateOrder creates an order idempotently using (actor_id, Idempotency-Key).
func (s *Service) CreateOrder(
	ctx context.Context,
	actor *auth.Actor,
	idempotencyKey string,
	req CreateOrderRequest,
) (order *domain.Order, statusCode int, replayed bool, appErr *domain.AppError) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return nil, 0, false, domain.NewAppError(400, "VALIDATION_ERROR", "Idempotency-Key header is required")
	}
	if _, err := uuid.Parse(req.RestaurantID); err != nil {
		return nil, 0, false, domain.NewAppError(400, "VALIDATION_ERROR", "restaurant_id must be a valid UUID")
	}

	if req.Dropoff == nil {
		if req.DeliveryLocation != nil {
			req.Dropoff = req.DeliveryLocation
		} else if req.DeliveryAddress != nil {
			req.Dropoff = req.DeliveryAddress
		}
	}

	var computedTotal int64
	for i := range req.Items {
		if req.Items[i].Quantity < 0 {
			return nil, 0, false, domain.NewAppError(400, "VALIDATION_ERROR", fmt.Sprintf("items[%d].quantity must be > 0", i))
		}
		if req.Items[i].Quantity == 0 {
			req.Items[i].Quantity = 1
		}
		if req.Items[i].UnitPrice < 0 {
			return nil, 0, false, domain.NewAppError(400, "VALIDATION_ERROR", fmt.Sprintf("items[%d].unit_price must be >= 0", i))
		}
		computedTotal += int64(req.Items[i].Quantity) * req.Items[i].UnitPrice
	}
	total := req.Total
	if total == 0 && req.Amount > 0 {
		total = req.Amount
	}
	if total == 0 && computedTotal > 0 {
		total = computedTotal
	}
	if total <= 0 {
		return nil, 0, false, domain.NewAppError(400, "VALIDATION_ERROR", "total must be > 0 (minor currency units)")
	}
	if req.Dropoff != nil && !domain.ValidCoordinates(req.Dropoff.Lat, req.Dropoff.Lng) {
		return nil, 0, false, domain.NewAppError(400, "VALIDATION_ERROR", "dropoff coordinates are invalid")
	}

	reqHash := hashCreateRequest(req, total)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to begin transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize concurrent identical idempotency key attempts for the same actor.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, actor.ID+":"+idempotencyKey); err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to acquire idempotency lock")
	}

	var existingHash string
	var existingStatus int
	var existingBody []byte
	err = tx.QueryRow(ctx,
		`SELECT request_hash, status_code, response_body
		 FROM idempotency_keys
		 WHERE actor_id = $1 AND endpoint = 'POST /api/orders' AND idempotency_key = $2`,
		actor.ID, idempotencyKey,
	).Scan(&existingHash, &existingStatus, &existingBody)
	if err == nil {
		if existingHash != reqHash {
			return nil, 0, false, domain.NewAppError(409, "IDEMPOTENCY_CONFLICT", "Idempotency-Key was already used with a different request payload")
		}
		var savedOrder domain.Order
		if uErr := json.Unmarshal(existingBody, &savedOrder); uErr != nil {
			return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "corrupt idempotency record")
		}
		return &savedOrder, existingStatus, true, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to query idempotency record")
	}

	var restLat, restLng float64
	var avgPrep int
	err = tx.QueryRow(ctx,
		`SELECT lat, lng, avg_prep_seconds FROM restaurants WHERE id = $1`,
		req.RestaurantID,
	).Scan(&restLat, &restLng, &avgPrep)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, false, domain.NewAppError(404, "RESTAURANT_NOT_FOUND", "restaurant not found")
	} else if err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to lookup restaurant")
	}

	dropoff := domain.GeoPoint{
		Lat:     restLat + 0.008,
		Lng:     restLng + 0.008,
		Address: "Default City Dropoff",
	}
	if req.Dropoff != nil {
		dropoff = *req.Dropoff
	}

	distKm := domain.HaversineKm(restLat, restLng, dropoff.Lat, dropoff.Lng)
	transitSec := int(math.Round((distKm * 1.3 / 6.1) * 1000.0 / 1000.0)) // 1.3 road factor, ~22 km/h = 6.1 m/s
	if transitSec < 120 {
		transitSec = 120
	}
	promisedETA := avgPrep + transitSec + 180

	surgeMult := 1.0
	if s.surge != nil {
		surgeMult = s.surge.GetSurgeMultiplier(ctx, restLat, restLng)
	}

	items := req.Items
	if items == nil {
		items = []domain.OrderItem{}
	}
	itemsJSON, _ := json.Marshal(items)

	orderID := uuid.NewString()
	now := time.Now().UTC()
	var placedAt time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (
			id, customer_id, restaurant_id, status, payment_status, total, items,
			dropoff_lat, dropoff_lng, dropoff_address, version, promised_eta_seconds,
			current_eta_seconds, eta_quality, surge_multiplier, placed_at, updated_at
		) VALUES (
			$1, $2, $3, 'PLACED', 'PENDING', $4, $5,
			$6, $7, $8, 1, $9,
			$9, 'ESTIMATED', $10, $11, $11
		) RETURNING placed_at`,
		orderID, actor.ID, req.RestaurantID, total, itemsJSON,
		dropoff.Lat, dropoff.Lng, dropoff.Address, promisedETA, surgeMult, now,
	).Scan(&placedAt)
	if err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to create order")
	}

	created := &domain.Order{
		ID:                 orderID,
		CustomerID:         actor.ID,
		RestaurantID:       req.RestaurantID,
		Status:             domain.StatusPlaced,
		PaymentStatus:      domain.PaymentPending,
		Total:              total,
		Items:              items,
		Dropoff:            dropoff,
		RestaurantLocation: &domain.GeoPoint{Lat: restLat, Lng: restLng},
		Version:            1,
		PromisedETASeconds: promisedETA,
		ETASeconds:         &promisedETA,
		ETAQuality:         "ESTIMATED",
		SurgeMultiplier:    surgeMult,
		AsOf:               placedAt,
		PlacedAt:           placedAt,
		UpdatedAt:          placedAt,
	}

	evPayload, _ := json.Marshal(map[string]any{
		"order_id":         orderID,
		"status":           domain.StatusPlaced,
		"payment_status":   domain.PaymentPending,
		"total":            total,
		"surge_multiplier": surgeMult,
	})
	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (event_id, order_id, order_version, event_type, payload)
		 VALUES ($1, $2, 1, 'order.placed', $3)`,
		uuid.NewString(), orderID, evPayload,
	); err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to record order event")
	}

	respBytes, _ := json.Marshal(created)
	if _, err := tx.Exec(ctx,
		`INSERT INTO idempotency_keys (id, actor_id, endpoint, idempotency_key, request_hash, status_code, response_body)
		 VALUES ($1, $2, 'POST /api/orders', $3, $4, 201, $5)`,
		uuid.NewString(), actor.ID, idempotencyKey, reqHash, respBytes,
	); err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to save idempotency key")
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, 0, false, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit order")
	}

	if s.publisher != nil {
		s.publisher.PublishOrderEvent(orderID, 1, "status_update", map[string]any{
			"order_id":       orderID,
			"status":         domain.StatusPlaced,
			"payment_status": domain.PaymentPending,
			"version":        1,
			"eta_seconds":    promisedETA,
			"eta_quality":    "ESTIMATED",
			"as_of":          placedAt,
		})
	}

	return created, 201, false, nil
}

// TransitionStatusRequest defines the payload for POST /api/orders/:id/status.
type TransitionStatusRequest struct {
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

// TransitionStatus enforces the order state machine, atomic job enqueue on READY, slot release on DELIVERED, and refund recording on cancellation.
func (s *Service) TransitionStatus(
	ctx context.Context,
	actor *auth.Actor,
	orderID string,
	targetStr string,
	reason string,
	opKey string,
) (*domain.Order, *domain.AppError) {
	if _, err := uuid.Parse(orderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid order id")
	}
	normalized := strings.ToUpper(strings.TrimSpace(targetStr))
	if normalized == "CANCELED" {
		normalized = string(domain.StatusCancelled)
	}
	target := domain.OrderStatus(normalized)
	if !domain.ValidStatus(string(target)) {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid target status")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to begin transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if opKey != "" {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, actor.ID+":status:"+opKey); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to lock operation receipt")
		}
		var savedOrderID, savedTarget string
		var savedBody []byte
		err := tx.QueryRow(ctx,
			`SELECT order_id::text, target_status, response_body
			 FROM operation_receipts WHERE actor_id = $1 AND operation_key = $2`,
			actor.ID, opKey,
		).Scan(&savedOrderID, &savedTarget, &savedBody)
		if err == nil {
			if savedOrderID != orderID || savedTarget != string(target) {
				return nil, domain.NewAppError(409, "IDEMPOTENCY_CONFLICT", "operation key reused for different status transition")
			}
			var saved domain.Order
			if json.Unmarshal(savedBody, &saved) == nil {
				return &saved, nil
			}
		}
	}

	var curStatus, payStatus, custID, restID string
	var riderID *string
	var version int64
	var surgeMult float64
	err = tx.QueryRow(ctx, `
		SELECT status, payment_status, customer_id::text, restaurant_id::text, rider_id::text, version, surge_multiplier
		FROM orders WHERE id = $1 FOR UPDATE
	`, orderID).Scan(&curStatus, &payStatus, &custID, &restID, &riderID, &version, &surgeMult)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.NewAppError(404, "ORDER_NOT_FOUND", "order not found")
	} else if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to load order")
	}

	if appErr := domain.ValidateTransition(
		domain.OrderStatus(curStatus),
		target,
		domain.PaymentStatus(payStatus),
		actor.Role,
		actor.ID,
		custID,
		restID,
		riderID,
	); appErr != nil {
		return nil, appErr
	}

	newVersion := version + 1
	now := time.Now().UTC()
	newPayStatus := payStatus

	switch target {
	case domain.StatusAccepted:
		_, err = tx.Exec(ctx,
			`UPDATE orders SET status = 'ACCEPTED', accepted_at = $2, version = $3, updated_at = $2 WHERE id = $1`,
			orderID, now, newVersion,
		)
	case domain.StatusReady:
		_, err = tx.Exec(ctx,
			`UPDATE orders SET status = 'READY', ready_at = $2, version = $3, updated_at = $2 WHERE id = $1`,
			orderID, now, newVersion,
		)
		if err == nil {
			priority := surgeMult * 100.0
			_, err = tx.Exec(ctx, `
				INSERT INTO dispatch_jobs (id, order_id, status, priority, attempts, generation, available_at, created_at, updated_at)
				VALUES ($1, $2, 'PENDING', $3, 0, 1, $4, $4, $4)
				ON CONFLICT (order_id) DO UPDATE
				SET status = 'PENDING', available_at = $4, locked_until = NULL, locked_by = NULL, updated_at = $4
			`, uuid.NewString(), orderID, priority, now)
		}
		if err == nil {
			_, _ = tx.Exec(ctx, `SELECT pg_notify('dispatch_wakeup', $1)`, orderID)
		}
	case domain.StatusPickedUp:
		var hasClaim bool
		if err = tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM dispatch_claims WHERE order_id = $1 AND status = 'ACCEPTED')`,
			orderID,
		).Scan(&hasClaim); err == nil && !hasClaim {
			return nil, domain.NewAppError(409, "NO_ACTIVE_ASSIGNMENT", "order has no confirmed rider assignment")
		}
		if err == nil {
			_, err = tx.Exec(ctx,
				`UPDATE orders SET status = 'PICKED_UP', picked_up_at = $2, version = $3, updated_at = $2 WHERE id = $1`,
				orderID, now, newVersion,
			)
		}
	case domain.StatusDelivered:
		_, err = tx.Exec(ctx,
			`UPDATE dispatch_claims SET status = 'COMPLETED', closed_at = $2 WHERE order_id = $1 AND status IN ('ACCEPTED', 'OFFERED')`,
			orderID, now,
		)
		if err == nil {
			_, err = tx.Exec(ctx,
				`UPDATE orders SET status = 'DELIVERED', delivered_at = $2, current_eta_seconds = 0, eta_quality = 'COMPLETED', version = $3, updated_at = $2 WHERE id = $1`,
				orderID, now, newVersion,
			)
		}
	case domain.StatusCancelled:
		_, err = tx.Exec(ctx,
			`UPDATE dispatch_claims SET status = 'CANCELLED', closed_at = $2 WHERE order_id = $1 AND status IN ('OFFERED', 'ACCEPTED')`,
			orderID, now,
		)
		if err == nil {
			_, err = tx.Exec(ctx,
				`UPDATE dispatch_jobs SET status = 'CANCELLED', updated_at = $2 WHERE order_id = $1 AND status = 'PENDING'`,
				orderID, now,
			)
		}
		if err == nil && payStatus == string(domain.PaymentPaid) {
			newPayStatus = string(domain.PaymentRefundPending)
			var total int64
			_ = tx.QueryRow(ctx, `SELECT total FROM orders WHERE id = $1`, orderID).Scan(&total)
			_, err = tx.Exec(ctx, `
				INSERT INTO refunds (id, order_id, refund_operation_id, amount, status, reason, created_at, updated_at)
				VALUES ($1, $2, $3, $4, 'PENDING', $5, $6, $6)
				ON CONFLICT (order_id) DO NOTHING
			`, uuid.NewString(), orderID, uuid.NewString(), total, reason, now)
		}
		if err == nil {
			var cancelReason *string
			if strings.TrimSpace(reason) != "" {
				r := strings.TrimSpace(reason)
				cancelReason = &r
			}
			_, err = tx.Exec(ctx,
				`UPDATE orders SET status = 'CANCELLED', payment_status = $2, cancel_reason = $3, cancelled_at = $4, current_eta_seconds = NULL, eta_quality = 'CANCELLED', version = $5, updated_at = $4 WHERE id = $1`,
				orderID, newPayStatus, cancelReason, now, newVersion,
			)
		}
	}

	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to update order state")
	}

	evPayload, _ := json.Marshal(map[string]any{
		"order_id":       orderID,
		"from_status":    curStatus,
		"status":         target,
		"payment_status": newPayStatus,
		"actor_role":     actor.Role,
		"reason":         reason,
	})
	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (event_id, order_id, order_version, event_type, payload)
		 VALUES ($1, $2, $3, $4, $5)`,
		uuid.NewString(), orderID, newVersion, "order."+strings.ToLower(string(target)), evPayload,
	); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to record transition event")
	}

	updatedOrder, loadErr := loadOrderTx(ctx, tx, orderID, s.offlineAfter)
	if loadErr != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to reload updated order")
	}

	if opKey != "" {
		b, _ := json.Marshal(updatedOrder)
		_, _ = tx.Exec(ctx,
			`INSERT INTO operation_receipts (actor_id, operation_key, order_id, target_status, status_code, response_body)
			 VALUES ($1, $2, $3, $4, 200, $5) ON CONFLICT DO NOTHING`,
			actor.ID, opKey, orderID, string(target), b,
		)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit status update")
	}

	if target == domain.StatusReady && s.dispatcher != nil {
		s.dispatcher.Wakeup()
	}

	if s.publisher != nil {
		eventPayload := map[string]any{
			"order_id":       updatedOrder.ID,
			"status":         updatedOrder.Status,
			"payment_status": updatedOrder.PaymentStatus,
			"version":        updatedOrder.Version,
			"eta_seconds":    updatedOrder.ETASeconds,
			"eta_quality":    updatedOrder.ETAQuality,
			"rider_id":       updatedOrder.RiderID,
			"as_of":          updatedOrder.AsOf,
		}
		if updatedOrder.RiderLocation != nil {
			eventPayload["rider_location"] = updatedOrder.RiderLocation
		}
		s.publisher.PublishOrderEvent(orderID, updatedOrder.Version, "status_update", eventPayload)
	}

	return updatedOrder, nil
}

// PaymentWebhookEvent matches POST /api/payments/webhook body contract.
type PaymentWebhookEvent struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		OrderID string `json:"order_id"`
		Amount  int64  `json:"amount"`
	} `json:"data"`
}

// VerifyWebhookSignature validates X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>.
func VerifyWebhookSignature(secret, sigHeader string, rawBody []byte, now time.Time, tolerance time.Duration) *domain.AppError {
	if strings.TrimSpace(sigHeader) == "" {
		return domain.NewAppError(401, "INVALID_SIGNATURE", "missing X-Signature header")
	}

	var tStr string
	var v1Hexes []string
	for _, part := range strings.Split(sigHeader, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			tStr = strings.TrimSpace(kv[1])
		case "v1":
			v1Hexes = append(v1Hexes, strings.TrimSpace(kv[1]))
		}
	}

	if tStr == "" || len(v1Hexes) == 0 {
		return domain.NewAppError(401, "INVALID_SIGNATURE", "malformed X-Signature header")
	}
	tsSec, err := strconv.ParseInt(tStr, 10, 64)
	if err != nil {
		return domain.NewAppError(401, "INVALID_SIGNATURE", "invalid signature timestamp")
	}
	diff := now.Unix() - tsSec
	if diff < 0 {
		diff = -diff
	}
	if tolerance > 0 && diff > int64(tolerance.Seconds()) {
		return domain.NewAppError(401, "SIGNATURE_EXPIRED", "webhook signature timestamp is outside tolerance window")
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tStr))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	expectedMAC := mac.Sum(nil)

	for _, candidate := range v1Hexes {
		decoded, err := hex.DecodeString(candidate)
		if err != nil {
			continue
		}
		if hmac.Equal(decoded, expectedMAC) {
			return nil
		}
	}

	return domain.NewAppError(401, "INVALID_SIGNATURE", "webhook HMAC signature verification failed")
}

// ProcessPaymentWebhook verifies signature, rejects replays with 409, and marks order PAID atomically.
func (s *Service) ProcessPaymentWebhook(
	ctx context.Context,
	sigHeader string,
	rawBody []byte,
) (*domain.Order, *domain.AppError) {
	if appErr := VerifyWebhookSignature(s.webhookSecret, sigHeader, rawBody, time.Now().UTC(), s.webhookTolerance); appErr != nil {
		return nil, appErr
	}

	var evt PaymentWebhookEvent
	if err := json.Unmarshal(rawBody, &evt); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid webhook JSON payload")
	}
	if strings.TrimSpace(evt.ID) == "" || strings.TrimSpace(evt.Type) == "" {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "webhook id and type are required")
	}
	if _, err := uuid.Parse(evt.Data.OrderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "data.order_id must be a valid UUID")
	}
	if evt.Data.Amount <= 0 {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "data.amount must be > 0")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to begin payment transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Reject replays of an already processed provider event ID with 409 and zero side effects.
	var alreadySeen bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM payment_events WHERE provider_event_id = $1)`,
		evt.ID,
	).Scan(&alreadySeen); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to check payment event idempotency")
	}
	if alreadySeen {
		return nil, domain.NewAppError(409, "DUPLICATE_PAYMENT_EVENT", "payment webhook event has already been processed")
	}

	var status, payStatus string
	var total, version int64
	err = tx.QueryRow(ctx,
		`SELECT status, payment_status, total, version FROM orders WHERE id = $1 FOR UPDATE`,
		evt.Data.OrderID,
	).Scan(&status, &payStatus, &total, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.NewAppError(404, "ORDER_NOT_FOUND", "order not found")
	} else if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to load order for payment")
	}

	if evt.Type != "payment.succeeded" {
		if _, err := tx.Exec(ctx,
			`INSERT INTO payment_events (id, provider_event_id, order_id, event_type, amount, raw_payload)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			uuid.NewString(), evt.ID, evt.Data.OrderID, evt.Type, evt.Data.Amount, rawBody,
		); err != nil {
			if strings.Contains(err.Error(), "23505") {
				return nil, domain.NewAppError(409, "DUPLICATE_PAYMENT_EVENT", "payment webhook event has already been processed")
			}
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to record payment event")
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit payment event")
		}
		order, _ := s.GetOrderUnchecked(ctx, evt.Data.OrderID)
		return order, nil
	}

	if payStatus == string(domain.PaymentPaid) {
		return nil, domain.NewAppError(409, "ORDER_ALREADY_PAID", "order payment has already succeeded")
	}
	if evt.Data.Amount != total {
		return nil, domain.NewAppError(400, "PAYMENT_AMOUNT_MISMATCH", "payment amount does not match order total", map[string]any{
			"expected_total": total,
			"received":       evt.Data.Amount,
		})
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO payment_events (id, provider_event_id, order_id, event_type, amount, raw_payload)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		uuid.NewString(), evt.ID, evt.Data.OrderID, evt.Type, evt.Data.Amount, rawBody,
	); err != nil {
		if strings.Contains(err.Error(), "23505") {
			return nil, domain.NewAppError(409, "DUPLICATE_PAYMENT_EVENT", "duplicate payment event or already paid order")
		}
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to record payment event")
	}

	now := time.Now().UTC()
	newVersion := version + 1
	paymentStatus := domain.PaymentPaid
	if status == string(domain.StatusCancelled) {
		paymentStatus = domain.PaymentRefundPending
		if _, err := tx.Exec(ctx, `INSERT INTO refunds (id, order_id, refund_operation_id, amount, status, reason, created_at, updated_at)
			VALUES ($1, $2, $3, $4, 'PENDING', 'Payment received after cancellation', $5, $5)`, uuid.NewString(), evt.Data.OrderID, uuid.NewString(), total, now); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to record refund obligation")
		}
	}
	if _, err := tx.Exec(ctx,
		`UPDATE orders SET payment_status = $4, paid_at = $2, version = $3, updated_at = $2 WHERE id = $1`,
		evt.Data.OrderID, now, newVersion, paymentStatus,
	); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to mark order paid")
	}

	evPayload, _ := json.Marshal(map[string]any{
		"order_id":          evt.Data.OrderID,
		"provider_event_id": evt.ID,
		"amount":            evt.Data.Amount,
		"payment_status":    paymentStatus,
	})
	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (event_id, order_id, order_version, event_type, payload)
		 VALUES ($1, $2, $3, 'payment.succeeded', $4)`,
		uuid.NewString(), evt.Data.OrderID, newVersion, evPayload,
	); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to record payment order event")
	}

	order, err := loadOrderTx(ctx, tx, evt.Data.OrderID, s.offlineAfter)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to load paid order")
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit payment")
	}

	if s.publisher != nil {
		s.publisher.PublishOrderEvent(order.ID, order.Version, "status_update", map[string]any{
			"order_id":       order.ID,
			"status":         order.Status,
			"payment_status": order.PaymentStatus,
			"version":        order.Version,
			"as_of":          order.AsOf,
		})
	}

	return order, nil
}

// AuthorizeAndGetOrder fetches an order while enforcing role and resource ownership.
func (s *Service) AuthorizeAndGetOrder(ctx context.Context, actor *auth.Actor, orderID string) (*domain.Order, *domain.AppError) {
	if _, err := uuid.Parse(orderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "invalid order id")
	}
	order, err := s.GetOrderUnchecked(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.NewAppError(404, "ORDER_NOT_FOUND", "order not found")
	} else if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to fetch order")
	}

	if err := s.CheckOrderAccess(ctx, actor, order); err != nil {
		return nil, err
	}
	return order, nil
}

// CheckOrderAccess verifies whether actor may inspect order details or tracking stream.
func (s *Service) CheckOrderAccess(ctx context.Context, actor *auth.Actor, order *domain.Order) *domain.AppError {
	if actor == nil {
		return domain.NewAppError(401, "UNAUTHORIZED", "missing actor")
	}
	switch actor.Role {
	case domain.RoleAdmin:
		return nil
	case domain.RoleCustomer:
		if actor.ID == order.CustomerID {
			return nil
		}
	case domain.RoleRestaurant:
		if actor.ID == order.RestaurantID {
			return nil
		}
	case domain.RoleRider:
		if order.RiderID != nil && actor.ID == *order.RiderID {
			return nil
		}
		var hasOffer bool
		_ = s.pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM dispatch_claims WHERE order_id = $1 AND rider_id = $2 AND status = 'OFFERED' AND expires_at > NOW())`,
			order.ID, actor.ID,
		).Scan(&hasOffer)
		if hasOffer {
			return nil
		}
	}
	return domain.NewAppError(403, "FORBIDDEN", "actor does not own or serve this order")
}

// GetOrderUnchecked loads an order and computes live rider location & ETA.
func (s *Service) GetOrderUnchecked(ctx context.Context, orderID string) (*domain.Order, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return loadOrderTx(ctx, tx, orderID, s.offlineAfter)
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func loadOrderTx(ctx context.Context, q queryRower, orderID string, offlineAfter time.Duration) (*domain.Order, error) {
	var o domain.Order
	var itemsRaw []byte
	var restLat, restLng float64
	var statusStr, payStr string

	err := q.QueryRow(ctx, `
		SELECT o.id::text, o.customer_id::text, o.restaurant_id::text, o.rider_id::text,
		       o.status, o.payment_status, o.total, o.items,
		       o.dropoff_lat, o.dropoff_lng, o.dropoff_address,
		       r.lat, r.lng,
		       o.version, o.promised_eta_seconds, o.current_eta_seconds, o.eta_quality,
		       o.surge_multiplier, o.cancel_reason,
		       o.placed_at, o.paid_at, o.accepted_at, o.ready_at, o.picked_up_at,
		       o.delivered_at, o.cancelled_at, o.updated_at
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(
		&o.ID, &o.CustomerID, &o.RestaurantID, &o.RiderID,
		&statusStr, &payStr, &o.Total, &itemsRaw,
		&o.Dropoff.Lat, &o.Dropoff.Lng, &o.Dropoff.Address,
		&restLat, &restLng,
		&o.Version, &o.PromisedETASeconds, &o.ETASeconds, &o.ETAQuality,
		&o.SurgeMultiplier, &o.CancelReason,
		&o.PlacedAt, &o.PaidAt, &o.AcceptedAt, &o.ReadyAt, &o.PickedUpAt,
		&o.DeliveredAt, &o.CancelledAt, &o.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	o.Status = domain.OrderStatus(statusStr)
	o.PaymentStatus = domain.PaymentStatus(payStr)
	o.RestaurantLocation = &domain.GeoPoint{Lat: restLat, Lng: restLng}
	o.AsOf = time.Now().UTC()
	if len(itemsRaw) > 0 {
		_ = json.Unmarshal(itemsRaw, &o.Items)
	}
	if o.Items == nil {
		o.Items = []domain.OrderItem{}
	}

	// Do not leak precise rider location once completed/cancelled.
	if o.RiderID != nil && o.Status != domain.StatusDelivered && o.Status != domain.StatusCancelled {
		var lat, lng, speed, heading float64
		var lastSeen time.Time
		var isOnline bool
		locErr := q.QueryRow(ctx, `
			SELECT lat, lng, speed_mps, heading, last_seen_at, is_online
			FROM rider_locations WHERE rider_id = $1
		`, *o.RiderID).Scan(&lat, &lng, &speed, &heading, &lastSeen, &isOnline)
		if locErr == nil {
			fresh := isOnline && time.Since(lastSeen) <= offlineAfter
			o.RiderOnline = &fresh
			o.RiderLocation = &domain.RiderLocationSnapshot{
				Lat:      lat,
				Lng:      lng,
				SpeedMps: speed,
				Heading:  heading,
				AsOf:     lastSeen,
			}
			if !fresh {
				o.ETASeconds = nil
				o.ETAQuality = "STALE_SIGNAL"
			} else {
				eta := ComputeOrderETA(o.Status, restLat, restLng, o.Dropoff.Lat, o.Dropoff.Lng, lat, lng, speed)
				o.ETASeconds = &eta
				o.ETAQuality = "LIVE"
			}
		}
	} else if o.Status == domain.StatusDelivered {
		zero := 0
		o.ETASeconds = &zero
		o.ETAQuality = "COMPLETED"
	} else if o.Status == domain.StatusCancelled {
		o.ETASeconds = nil
		o.ETAQuality = "CANCELLED"
	}

	return &o, nil
}

// ComputeOrderETA estimates remaining delivery time in seconds from rider/restaurant/dropoff coordinates.
func ComputeOrderETA(
	status domain.OrderStatus,
	restLat, restLng float64,
	dropLat, dropLng float64,
	riderLat, riderLng float64,
	speedMps float64,
) int {
	if speedMps < 3.0 || speedMps > 15.0 {
		speedMps = 6.1 // ~22 km/h urban city average
	}
	const roadFactor = 1.3
	const pickupHandlingSec = 90.0
	const dropoffHandlingSec = 60.0

	var meters float64
	var handling float64
	if status == domain.StatusPickedUp {
		meters = domain.HaversineKm(riderLat, riderLng, dropLat, dropLng) * 1000.0 * roadFactor
		handling = dropoffHandlingSec
	} else {
		toRest := domain.HaversineKm(riderLat, riderLng, restLat, restLng) * 1000.0 * roadFactor
		toDrop := domain.HaversineKm(restLat, restLng, dropLat, dropLng) * 1000.0 * roadFactor
		meters = toRest + toDrop
		handling = pickupHandlingSec + dropoffHandlingSec
	}

	eta := int(math.Round(meters/speedMps + handling))
	if eta < 30 {
		eta = 30
	}
	return eta
}

func hashCreateRequest(req CreateOrderRequest, total int64) string {
	canon := struct {
		RestaurantID string             `json:"restaurant_id"`
		Items        []domain.OrderItem `json:"items"`
		Total        int64              `json:"total"`
		Dropoff      *domain.GeoPoint   `json:"dropoff"`
	}{
		RestaurantID: req.RestaurantID,
		Items:        req.Items,
		Total:        total,
		Dropoff:      req.Dropoff,
	}
	b, _ := json.Marshal(canon)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
