package support

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/config"
	"github.com/Dev-OSAbhi/Tomato/internal/dispatch"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AskRequest is the request body for POST /api/support/ask.
type AskRequest struct {
	OrderID  string `json:"order_id,omitempty"`
	Question string `json:"question"`
	Query    string `json:"query,omitempty"`
}

// ToolCallTrace records a server-executed read-only tool invocation and its real result.
type ToolCallTrace struct {
	Tool   string         `json:"tool"`
	Args   map[string]any `json:"args"`
	Result map[string]any `json:"result"`
}

// AskResponse is the grounded support answer backed by real database tool calls.
type AskResponse struct {
	OrderID             string             `json:"order_id"`
	Question            string             `json:"question"`
	Answer              string             `json:"answer"`
	Status              domain.OrderStatus `json:"status"`
	PaymentStatus       domain.PaymentStatus `json:"payment_status"`
	DelayClassification domain.DelayReason `json:"delay_classification"`
	IsLate              bool               `json:"is_late"`
	ETASeconds          *int               `json:"eta_seconds"`
	AsOf                time.Time          `json:"as_of"`
	ToolCalls           []ToolCallTrace    `json:"tool_calls"`
	Grounded            bool               `json:"grounded"`
	ModelUsed           string             `json:"model_used"`
}

// OpsDelayItem summarizes an order's delay classification for operations.
type OpsDelayItem struct {
	OrderID             string             `json:"order_id"`
	Status              domain.OrderStatus `json:"status"`
	DelayClassification domain.DelayReason `json:"delay_classification"`
	IsLate              bool               `json:"is_late"`
	ElapsedSeconds      int                `json:"elapsed_seconds"`
	PromisedETASeconds  int                `json:"promised_eta_seconds"`
}

// Service implements grounded AI support using server-scoped read-only tools.
type Service struct {
	pool       *pgxpool.Pool
	cfg        config.Config
	ordersSvc  *orders.Service
	dispatch   *dispatch.Service
	httpClient *http.Client
}

// NewService creates a support Service.
func NewService(pool *pgxpool.Pool, cfg config.Config, ordersSvc *orders.Service, disp *dispatch.Service) *Service {
	return &Service{
		pool:       pool,
		cfg:        cfg,
		ordersSvc:  ordersSvc,
		dispatch:   disp,
		httpClient: &http.Client{Timeout: 8 * time.Second},
	}
}

// Ask answers "where is my order?" and "why is it late?" strictly through read-only DB tool calls.
func (s *Service) Ask(ctx context.Context, actor *auth.Actor, req AskRequest) (*AskResponse, *domain.AppError) {
	if strings.TrimSpace(req.Question) == "" {
		req.Question = strings.TrimSpace(req.Query)
	}
	if strings.TrimSpace(req.Question) == "" {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "question is required")
	}

	orderID := strings.TrimSpace(req.OrderID)
	if orderID == "" {
		// Resolve caller's latest order if order_id was omitted.
		var latest string
		err := s.pool.QueryRow(ctx,
			`SELECT id::text FROM orders WHERE customer_id = $1 OR restaurant_id = $1 OR rider_id = $1 ORDER BY placed_at DESC LIMIT 1`,
			actor.ID,
		).Scan(&latest)
		if err != nil {
			return nil, domain.NewAppError(400, "VALIDATION_ERROR", "order_id is required when caller has no orders")
		}
		orderID = latest
	}
	if _, err := uuid.Parse(orderID); err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "order_id must be a valid UUID")
	}

	order, appErr := s.ordersSvc.AuthorizeAndGetOrder(ctx, actor, orderID)
	if appErr != nil {
		return nil, appErr
	}

	// Execute real DB tools (either via LLM tool-calling loop or deterministic execution).
	var traces []ToolCallTrace
	modelUsed := "deterministic-tools"
	var llmAnswer string

	if s.cfg.LLMAPIKey != "" {
		ans, toolTraces, err := s.runLLMToolLoop(ctx, order.ID, req.Question)
		if err == nil && len(toolTraces) > 0 && isAnswerGrounded(ans, order.Status) {
			llmAnswer = ans
			traces = toolTraces
			modelUsed = s.cfg.LLMModel
		}
	}

	if len(traces) == 0 {
		traces = []ToolCallTrace{
			s.execTool(ctx, order.ID, "get_order_status"),
			s.execTool(ctx, order.ID, "get_rider_telemetry"),
			s.execTool(ctx, order.ID, "get_dispatch_history"),
			s.execTool(ctx, order.ID, "classify_delay_reason"),
		}
	}

	statusRes := findToolResult(traces, "get_order_status")
	if statusRes == nil {
		statusRes = s.toolGetOrderStatus(ctx, order.ID)
	}
	telemetryRes := findToolResult(traces, "get_rider_telemetry")
	if telemetryRes == nil {
		telemetryRes = s.toolGetRiderTelemetry(ctx, order.ID)
	}
	dispatchRes := findToolResult(traces, "get_dispatch_history")
	if dispatchRes == nil {
		dispatchRes = s.toolGetDispatchHistory(ctx, order.ID)
	}
	delayRes := findToolResult(traces, "classify_delay_reason")
	if delayRes == nil {
		delayRes = s.toolClassifyDelayReason(ctx, order.ID)
	}

	delayReason, _ := delayRes["delay_classification"].(string)
	isLate, _ := delayRes["is_late"].(bool)

	answer := llmAnswer
	if answer == "" {
		answer = BuildGroundedAnswer(order, statusRes, telemetryRes, dispatchRes, delayRes)
	}

	return &AskResponse{
		OrderID:             order.ID,
		Question:            req.Question,
		Answer:              answer,
		Status:              order.Status,
		PaymentStatus:       order.PaymentStatus,
		DelayClassification: domain.DelayReason(delayReason),
		IsLate:              isLate,
		ETASeconds:          order.ETASeconds,
		AsOf:                time.Now().UTC(),
		ToolCalls:           traces,
		Grounded:            true,
		ModelUsed:           modelUsed,
	}, nil
}

// ListOpsDelays classifies active/recent delayed orders for operations visibility.
func (s *Service) ListOpsDelays(ctx context.Context, limit int) ([]OpsDelayItem, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, status, promised_eta_seconds,
		       GREATEST(EXTRACT(EPOCH FROM (NOW() - placed_at))::int, 0) AS elapsed_sec
		FROM orders
		WHERE status NOT IN ('DELIVERED', 'CANCELLED')
		ORDER BY placed_at ASC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type rowItem struct {
		id       string
		status   domain.OrderStatus
		promised int
		elapsed  int
	}
	var items []rowItem
	for rows.Next() {
		var r rowItem
		var st string
		if rows.Scan(&r.id, &st, &r.promised, &r.elapsed) == nil {
			r.status = domain.OrderStatus(st)
			items = append(items, r)
		}
	}
	rows.Close()

	out := make([]OpsDelayItem, 0, len(items))
	for _, r := range items {
		res := s.toolClassifyDelayReason(ctx, r.id)
		reason, _ := res["delay_classification"].(string)
		isLate, _ := res["is_late"].(bool)
		out = append(out, OpsDelayItem{
			OrderID:             r.id,
			Status:              r.status,
			DelayClassification: domain.DelayReason(reason),
			IsLate:              isLate,
			ElapsedSeconds:      r.elapsed,
			PromisedETASeconds:  r.promised,
		})
	}
	return out, nil
}

func (s *Service) execTool(ctx context.Context, orderID, name string) ToolCallTrace {
	var res map[string]any
	switch name {
	case "get_order_status":
		res = s.toolGetOrderStatus(ctx, orderID)
	case "get_rider_telemetry":
		res = s.toolGetRiderTelemetry(ctx, orderID)
	case "get_dispatch_history":
		res = s.toolGetDispatchHistory(ctx, orderID)
	case "classify_delay_reason":
		res = s.toolClassifyDelayReason(ctx, orderID)
	default:
		res = map[string]any{"error": "unknown tool"}
	}
	return ToolCallTrace{
		Tool:   name,
		Args:   map[string]any{"order_id": orderID},
		Result: res,
	}
}

func (s *Service) toolGetOrderStatus(ctx context.Context, orderID string) map[string]any {
	order, err := s.ordersSvc.GetOrderUnchecked(ctx, orderID)
	if err != nil {
		return map[string]any{"error": "order unavailable"}
	}
	elapsed := int(time.Since(order.PlacedAt).Seconds())
	if elapsed < 0 {
		elapsed = 0
	}
	return map[string]any{
		"order_id":             order.ID,
		"status":               string(order.Status),
		"payment_status":       string(order.PaymentStatus),
		"rider_id":             order.RiderID,
		"promised_eta_seconds": order.PromisedETASeconds,
		"current_eta_seconds":  order.ETASeconds,
		"eta_quality":          order.ETAQuality,
		"elapsed_seconds":      elapsed,
		"placed_at":            order.PlacedAt,
		"accepted_at":          order.AcceptedAt,
		"ready_at":             order.ReadyAt,
		"picked_up_at":         order.PickedUpAt,
		"delivered_at":         order.DeliveredAt,
		"cancelled_at":         order.CancelledAt,
		"as_of":                order.AsOf,
	}
}

func (s *Service) toolGetRiderTelemetry(ctx context.Context, orderID string) map[string]any {
	order, err := s.ordersSvc.GetOrderUnchecked(ctx, orderID)
	if err != nil || order.RiderID == nil {
		return map[string]any{
			"rider_assigned": false,
			"rider_online":   false,
		}
	}
	res := map[string]any{
		"rider_assigned": true,
		"rider_id":       *order.RiderID,
		"rider_online":   order.RiderOnline != nil && *order.RiderOnline,
	}
	if order.RiderLocation != nil {
		res["last_seen_at"] = order.RiderLocation.AsOf
		if order.RestaurantLocation != nil {
			res["distance_to_restaurant_km"] = round2(domain.HaversineKm(order.RiderLocation.Lat, order.RiderLocation.Lng, order.RestaurantLocation.Lat, order.RestaurantLocation.Lng))
		}
		res["distance_to_dropoff_km"] = round2(domain.HaversineKm(order.RiderLocation.Lat, order.RiderLocation.Lng, order.Dropoff.Lat, order.Dropoff.Lng))
	}
	return res
}

func (s *Service) toolGetDispatchHistory(ctx context.Context, orderID string) map[string]any {
	var totalOffers, expiredOffers, rejectedOffers, activeOffers int
	_ = s.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COUNT(*) FILTER (WHERE status = 'EXPIRED'),
			COUNT(*) FILTER (WHERE status = 'REJECTED'),
			COUNT(*) FILTER (WHERE status = 'OFFERED' AND expires_at > NOW())
		FROM dispatch_claims
		WHERE order_id = $1
	`, orderID).Scan(&totalOffers, &expiredOffers, &rejectedOffers, &activeOffers)

	var attempts int
	var lastErr *string
	_ = s.pool.QueryRow(ctx, `
		SELECT attempts, last_error FROM dispatch_jobs WHERE order_id = $1
	`, orderID).Scan(&attempts, &lastErr)

	var restLat, restLng float64
	_ = s.pool.QueryRow(ctx, `
		SELECT r.lat, r.lng FROM orders o JOIN restaurants r ON r.id = o.restaurant_id WHERE o.id = $1
	`, orderID).Scan(&restLat, &restLng)

	surge := s.dispatch.GetSurgeSnapshot(ctx, restLat, restLng)

	return map[string]any{
		"total_offers":       totalOffers,
		"expired_offers":     expiredOffers,
		"rejected_offers":    rejectedOffers,
		"active_offer_count": activeOffers,
		"dispatch_attempts":  attempts,
		"last_dispatch_note": lastErr,
		"available_supply":   surge.AvailableSupply,
		"active_demand":      surge.ActiveDemand,
		"surge_multiplier":   surge.Multiplier,
	}
}

func (s *Service) toolClassifyDelayReason(ctx context.Context, orderID string) map[string]any {
	order, err := s.ordersSvc.GetOrderUnchecked(ctx, orderID)
	if err != nil {
		return map[string]any{"delay_classification": string(domain.DelayUnknown), "is_late": false}
	}

	var avgPrepSec int
	_ = s.pool.QueryRow(ctx, `SELECT avg_prep_seconds FROM restaurants WHERE id = $1`, order.RestaurantID).Scan(&avgPrepSec)
	if avgPrepSec <= 0 {
		avgPrepSec = 600
	}

	disp := s.toolGetDispatchHistory(ctx, orderID)
	expiredOffers, _ := disp["expired_offers"].(int)
	availableSupply, _ := disp["available_supply"].(int)
	lastNote, _ := disp["last_dispatch_note"].(*string)

	now := time.Now().UTC()
	elapsed := int(now.Sub(order.PlacedAt).Seconds())
	if elapsed < 0 {
		elapsed = 0
	}

	riderOnline := order.RiderOnline != nil && *order.RiderOnline
	reason, isLate := ClassifyDelayFromEvidence(DelayEvidence{
		Status:             order.Status,
		PaymentStatus:      order.PaymentStatus,
		RiderAssigned:      order.RiderID != nil,
		RiderOnline:        riderOnline,
		ElapsedSeconds:     elapsed,
		PromisedETASeconds: order.PromisedETASeconds,
		CurrentETASeconds:  order.ETASeconds,
		AvgPrepSeconds:     avgPrepSec,
		AcceptedAt:         order.AcceptedAt,
		ReadyAt:            order.ReadyAt,
		PickedUpAt:         order.PickedUpAt,
		ExpiredOffers:      expiredOffers,
		AvailableSupply:    availableSupply,
		LastDispatchNote:   lastNote,
		Now:                now,
	})

	return map[string]any{
		"delay_classification": string(reason),
		"is_late":              isLate,
		"elapsed_seconds":      elapsed,
		"promised_eta_seconds": order.PromisedETASeconds,
		"expired_offers":       expiredOffers,
		"available_supply":     availableSupply,
	}
}

// DelayEvidence holds real database facts used to classify an order's delay status.
type DelayEvidence struct {
	Status             domain.OrderStatus
	PaymentStatus      domain.PaymentStatus
	RiderAssigned      bool
	RiderOnline        bool
	ElapsedSeconds     int
	PromisedETASeconds int
	CurrentETASeconds  *int
	AvgPrepSeconds     int
	AcceptedAt         *time.Time
	ReadyAt            *time.Time
	PickedUpAt         *time.Time
	ExpiredOffers      int
	AvailableSupply    int
	LastDispatchNote   *string
	Now                time.Time
}

// ClassifyDelayFromEvidence determines whether an order is late and classifies the root cause.
func ClassifyDelayFromEvidence(e DelayEvidence) (domain.DelayReason, bool) {
	if e.Status == domain.StatusDelivered || e.Status == domain.StatusCancelled {
		late := e.ElapsedSeconds > e.PromisedETASeconds
		if !late {
			return domain.DelayOnTime, false
		}
		return domain.DelayUnknown, true
	}

	projectedExceeds := e.CurrentETASeconds != nil && (e.ElapsedSeconds+*e.CurrentETASeconds) > e.PromisedETASeconds
	pastPromise := e.ElapsedSeconds > e.PromisedETASeconds
	isLate := pastPromise || projectedExceeds

	// Check active bottlenecks even before overall promised ETA expires.
	if e.Status == domain.StatusPlaced && e.PaymentStatus == domain.PaymentPending {
		if e.ElapsedSeconds > 120 {
			return domain.DelayPaymentPending, true
		}
		return domain.DelayOnTime, false
	}

	if e.RiderAssigned && !e.RiderOnline {
		return domain.DelayStaleRiderSignal, true
	}

	if e.Status == domain.StatusReady && !e.RiderAssigned {
		waitReady := 0
		if e.ReadyAt != nil {
			waitReady = int(e.Now.Sub(*e.ReadyAt).Seconds())
		}
		if e.ExpiredOffers > 0 {
			return domain.DelayOfferTimeout, isLate || waitReady > 30
		}
		if e.AvailableSupply == 0 || (e.LastDispatchNote != nil && strings.Contains(*e.LastDispatchNote, "no eligible rider")) {
			return domain.DelayRiderShortage, isLate || waitReady > 30
		}
	}

	if e.Status == domain.StatusAccepted && e.AcceptedAt != nil {
		prepElapsed := int(e.Now.Sub(*e.AcceptedAt).Seconds())
		if prepElapsed > e.AvgPrepSeconds {
			return domain.DelayPreparation, true
		}
	}

	if e.AcceptedAt != nil && e.ReadyAt != nil {
		prepDuration := int(e.ReadyAt.Sub(*e.AcceptedAt).Seconds())
		if isLate && prepDuration > e.AvgPrepSeconds {
			return domain.DelayPreparation, true
		}
	}

	if e.Status == domain.StatusPickedUp && isLate {
		return domain.DelayTransit, true
	}

	if isLate {
		return domain.DelayUnknown, true
	}
	return domain.DelayOnTime, false
}

// BuildGroundedAnswer creates a clear, factual support message strictly from verified tool results.
func BuildGroundedAnswer(
	order *domain.Order,
	statusRes, telemetryRes, dispatchRes, delayRes map[string]any,
) string {
	reason, _ := delayRes["delay_classification"].(string)
	isLate, _ := delayRes["is_late"].(bool)
	expiredOffers, _ := dispatchRes["expired_offers"].(int)
	supply, _ := dispatchRes["available_supply"].(int)

	var b strings.Builder
	fmt.Fprintf(&b, "Order %s is currently %s (payment: %s, verified as of %s).",
		order.ID, order.Status, order.PaymentStatus, order.AsOf.Format(time.RFC3339))

	if order.ETASeconds != nil {
		fmt.Fprintf(&b, " Current ETA is %d seconds (%s).", *order.ETASeconds, order.ETAQuality)
	} else if order.ETAQuality == "STALE_SIGNAL" {
		b.WriteString(" Live ETA is temporarily unavailable because the rider's GPS signal has been silent for over 60 seconds.")
	}

	if order.RiderID != nil {
		online, _ := telemetryRes["rider_online"].(bool)
		if online {
			if dDrop, ok := telemetryRes["distance_to_dropoff_km"].(float64); ok {
				fmt.Fprintf(&b, " Assigned rider %s is online (%.2f km from dropoff).", *order.RiderID, dDrop)
			}
		} else if lastSeen, ok := telemetryRes["last_seen_at"].(time.Time); ok {
			fmt.Fprintf(&b, " Assigned rider %s was last seen at %s.", *order.RiderID, lastSeen.Format(time.RFC3339))
		}
	}

	if !isLate && reason == string(domain.DelayOnTime) {
		b.WriteString(" Your order is currently on track within its estimated delivery window.")
	} else {
		switch domain.DelayReason(reason) {
		case domain.DelayPaymentPending:
			b.WriteString(" Delay reason: PAYMENT_PENDING — waiting for payment confirmation before the restaurant can accept.")
		case domain.DelayPreparation:
			b.WriteString(" Delay reason: PREPARATION_DELAY — kitchen preparation has exceeded the expected prep time.")
		case domain.DelayOfferTimeout:
			fmt.Fprintf(&b, " Delay reason: OFFER_TIMEOUT — %d rider offer(s) timed out and dispatch is offering to the next nearby rider.", expiredOffers)
		case domain.DelayRiderShortage:
			fmt.Fprintf(&b, " Delay reason: RIDER_SHORTAGE — no free riders are currently available nearby (available slots: %d); dispatch will assign one as soon as supply opens.", supply)
		case domain.DelayStaleRiderSignal:
			b.WriteString(" Delay reason: STALE_RIDER_SIGNAL — the assigned rider has not sent a GPS ping for over 60 seconds.")
		case domain.DelayTransit:
			b.WriteString(" Delay reason: TRANSIT_DELAY — the rider has picked up the order, and transit is taking longer than initially promised.")
		default:
			fmt.Fprintf(&b, " Delay reason: %s.", reason)
		}
	}
	_ = statusRes
	return b.String()
}

func (s *Service) runLLMToolLoop(ctx context.Context, orderID, question string) (string, []ToolCallTrace, error) {
	tools := []map[string]any{
		toolDef("get_order_status", "Fetch real authoritative order status, timestamps, payment status, and ETA."),
		toolDef("get_rider_telemetry", "Fetch assigned rider online status, last GPS ping timestamp, and distances."),
		toolDef("get_dispatch_history", "Fetch offer attempts, expired timeouts, and local rider supply metrics."),
		toolDef("classify_delay_reason", "Classify whether the order is late and the evidenced operational delay reason."),
	}

	messages := []map[string]any{
		{
			"role":    "system",
			"content": "You are Tomato customer support. You MUST call the provided tools to read real order data and NEVER invent statuses, ETAs, or reasons. Cite exact verified facts.",
		},
		{
			"role":    "user",
			"content": fmt.Sprintf("Order ID: %s\nQuestion: %s", orderID, question),
		},
	}

	var traces []ToolCallTrace
	endpoint := strings.TrimRight(s.cfg.LLMBaseURL, "/") + "/chat/completions"

	for step := 0; step < 3; step++ {
		reqBody, _ := json.Marshal(map[string]any{
			"model":       s.cfg.LLMModel,
			"messages":    messages,
			"tools":       tools,
			"tool_choice": "auto",
			"temperature": 0,
		})
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
		if err != nil {
			return "", nil, err
		}
		httpReq.Header.Set("Authorization", "Bearer "+s.cfg.LLMAPIKey)
		httpReq.Header.Set("Content-Type", "application/json")

		resp, err := s.httpClient.Do(httpReq)
		if err != nil {
			return "", nil, err
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			return "", nil, fmt.Errorf("llm status %d", resp.StatusCode)
		}

		var parsed struct {
			Choices []struct {
				Message struct {
					Content   string `json:"content"`
					ToolCalls []struct {
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil || len(parsed.Choices) == 0 {
			return "", nil, fmt.Errorf("invalid llm response")
		}

		msg := parsed.Choices[0].Message
		if len(msg.ToolCalls) == 0 {
			return msg.Content, traces, nil
		}

		assistantMsg := map[string]any{
			"role":       "assistant",
			"content":    msg.Content,
			"tool_calls": msg.ToolCalls,
		}
		messages = append(messages, assistantMsg)

		for _, tc := range msg.ToolCalls {
			trace := s.execTool(ctx, orderID, tc.Function.Name)
			traces = append(traces, trace)
			resJSON, _ := json.Marshal(trace.Result)
			messages = append(messages, map[string]any{
				"role":         "tool",
				"tool_call_id": tc.ID,
				"content":      string(resJSON),
			})
		}
	}
	return "", traces, fmt.Errorf("tool loop exceeded steps")
}

func toolDef(name, desc string) map[string]any {
	return map[string]any{
		"type": "function",
		"function": map[string]any{
			"name":        name,
			"description": desc,
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"order_id": map[string]any{"type": "string"},
				},
				"required": []string{"order_id"},
			},
		},
	}
}

func isAnswerGrounded(answer string, realStatus domain.OrderStatus) bool {
	if strings.TrimSpace(answer) == "" {
		return false
	}
	return strings.Contains(strings.ToUpper(answer), string(realStatus))
}

func findToolResult(traces []ToolCallTrace, name string) map[string]any {
	for _, t := range traces {
		if t.Tool == name {
			return t.Result
		}
	}
	return nil
}

func round2(v float64) float64 {
	return float64(int(v*100+0.5)) / 100
}
