package tracking

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SSEEvent is an outbound Server-Sent Event frame.
type SSEEvent struct {
	ID      string
	Event   string
	Data    string
	Version int64
}

type subscriber struct {
	id uint64
	ch chan SSEEvent
}

// Hub fans out committed order updates and rider locations to connected SSE clients.
type Hub struct {
	mu     sync.RWMutex
	subs   map[string]map[uint64]*subscriber
	nextID atomic.Uint64
}

// NewHub initializes a realtime SSE tracking hub.
func NewHub() *Hub {
	return &Hub{
		subs: make(map[string]map[uint64]*subscriber),
	}
}

// Subscribe registers a buffered channel for orderID and returns a cleanup function.
func (h *Hub) Subscribe(orderID string) (<-chan SSEEvent, func()) {
	id := h.nextID.Add(1)
	sub := &subscriber{
		id: id,
		ch: make(chan SSEEvent, 64),
	}

	h.mu.Lock()
	if h.subs[orderID] == nil {
		h.subs[orderID] = make(map[uint64]*subscriber)
	}
	h.subs[orderID][id] = sub
	h.mu.Unlock()

	cleanup := func() {
		h.mu.Lock()
		if m, ok := h.subs[orderID]; ok {
			delete(m, id)
			if len(m) == 0 {
				delete(h.subs, orderID)
			}
		}
		h.mu.Unlock()
	}

	return sub.ch, cleanup
}

// PublishOrderEvent broadcasts a versioned update to all viewers tracking orderID.
func (h *Hub) PublishOrderEvent(orderID string, version int64, eventType string, payload map[string]any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	ev := SSEEvent{

		Event:   eventType,
		Data:    string(b),
		Version: version,
	}

	if eventType == "status_update" && version > 0 {
		ev.ID = strconv.FormatInt(version, 10)
	}

	h.mu.RLock()
	m := h.subs[orderID]
	targets := make([]*subscriber, 0, len(m))
	for _, s := range m {
		targets = append(targets, s)
	}
	h.mu.RUnlock()

	for _, s := range targets {
		select {
		case s.ch <- ev:
		default:
			// Drop oldest buffered event to coalesce superseded GPS samples instead of blocking publisher.
			select {
			case <-s.ch:
			default:
			}
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
}

// ActiveSubscriberCount returns total live SSE streams (used for health/metrics).
func (h *Hub) ActiveSubscriberCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	total := 0
	for _, m := range h.subs {
		total += len(m)
	}
	return total
}

// StreamOrderHandler serves GET /api/orders/:id/track over SSE.
func StreamOrderHandler(hub *Hub, orderSvc *orders.Service, pool *pgxpool.Pool) gin.HandlerFunc {
	return func(c *gin.Context) {
		actor := auth.CurrentActor(c)
		orderID := c.Param("id")

		// Subscribe BEFORE reading snapshot so no transition between snapshot and stream is missed.
		ch, unsubscribe := hub.Subscribe(orderID)
		defer unsubscribe()

		order, appErr := orderSvc.AuthorizeAndGetOrder(c.Request.Context(), actor, orderID)
		if appErr != nil {
			c.JSON(appErr.HTTPStatus, domain.ErrorResponse{
				Error: domain.APIError{
					Code:    appErr.Code,
					Message: appErr.Message,
					Details: appErr.Details,
				},
			})
			return
		}

		w := c.Writer
		flusher, ok := w.(http.Flusher)
		if !ok {
			c.JSON(http.StatusInternalServerError, domain.ErrorResponse{
				Error: domain.APIError{Code: "STREAMING_UNSUPPORTED", Message: "HTTP streaming not supported"},
			})
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)

		// Replay durable events if Last-Event-ID is a valid DB event sequence ID.
		lastIDHeader := c.GetHeader("Last-Event-ID")
		if lastIDHeader != "" && pool != nil {
			if lastSeq, err := strconv.ParseInt(lastIDHeader, 10, 64); err == nil && lastSeq > 0 {
				replayMissedEvents(c.Request.Context(), w, flusher, pool, orderID, lastSeq, order.Version)
			}
		}

		snapPayload, _ := json.Marshal(buildSnapshotPayload(order))
		writeSSEFrame(w, strconv.FormatInt(order.Version, 10), "snapshot", string(snapPayload))
		flusher.Flush()

		keepalive := time.NewTicker(15 * time.Second)
		defer keepalive.Stop()

		lastSentVersion := order.Version
		ctx := c.Request.Context()

		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-ch:
				// Coalesce/suppress older status versions while always allowing fresh GPS updates.
				if ev.Version > 0 && ev.Version < lastSentVersion {
					continue
				}
				if ev.Event == "status_update" && ev.Version > lastSentVersion {
					lastSentVersion = ev.Version
				}
				writeSSEFrame(w, ev.ID, ev.Event, ev.Data)
				flusher.Flush()
			case <-keepalive.C:
				_, _ = fmt.Fprint(w, ": keepalive\n\n")
				flusher.Flush()
			}
		}
	}
}

func buildSnapshotPayload(o *domain.Order) map[string]any {
	m := map[string]any{
		"order_id":       o.ID,
		"status":         o.Status,
		"payment_status": o.PaymentStatus,
		"version":        o.Version,
		"rider_id":       o.RiderID,
		"rider_online":   o.RiderOnline,
		"eta_seconds":    o.ETASeconds,
		"eta_quality":    o.ETAQuality,
		"as_of":          o.AsOf,
	}
	if o.RiderLocation != nil && o.Status != domain.StatusDelivered && o.Status != domain.StatusCancelled {
		m["rider_location"] = o.RiderLocation
	}
	return m
}

func replayMissedEvents(ctx context.Context, w http.ResponseWriter, flusher http.Flusher, pool *pgxpool.Pool, orderID string, afterSeq, throughVersion int64) {
	rows, err := pool.Query(ctx, `
		SELECT order_version, event_type, payload
		FROM order_events
		WHERE order_id = $1 AND order_version > $2 AND order_version <= $3
		ORDER BY order_version ASC
		LIMIT 50
	`, orderID, afterSeq, throughVersion)
	if err != nil {
		return
	}
	defer rows.Close()

	for rows.Next() {
		var seq int64
		var evType string
		var payload []byte
		if err := rows.Scan(&seq, &evType, &payload); err == nil {
			writeSSEFrame(w, fmt.Sprintf("%d", seq), evType, string(payload))
		}
	}
	flusher.Flush()
}

func writeSSEFrame(w http.ResponseWriter, id, event, data string) {
	if id != "" {
		_, _ = fmt.Fprintf(w, "id: %s\n", id)
	}
	if event != "" {
		_, _ = fmt.Fprintf(w, "event: %s\n", event)
	}
	_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
}
