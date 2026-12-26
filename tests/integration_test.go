package tests

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/api"
	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/config"
	"github.com/Dev-OSAbhi/Tomato/internal/db"
	"github.com/Dev-OSAbhi/Tomato/internal/dispatch"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/location"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/Dev-OSAbhi/Tomato/internal/support"
	"github.com/Dev-OSAbhi/Tomato/internal/tracking"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

const testWebhookSecret = "whsec_aiopen_r2_test"

type testHarness struct {
	pool     *pgxpool.Pool
	cfg      config.Config
	server   *httptest.Server
	dispatch *dispatch.Service
	locStore *location.Store
	hub      *tracking.Hub
	limiter  *api.RateLimiter
}

func setupHarness(t *testing.T, offerTimeout time.Duration, rateLimit bool) *testHarness {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://tomato@127.0.0.1:5433/tomato?sslmode=disable"
	}

	ctx := context.Background()
	pool, err := db.Connect(ctx, dsn)
	if err != nil {
		if os.Getenv("TEST_DATABASE_URL") != "" {
			t.Fatal("configured integration database is unavailable")
		}
		t.Skip("local integration database unavailable")
	}
	// Give each test an isolated namespace even when the DSN points at a populated database.
	adminPool := pool
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = adminPool.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := adminPool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, err)
		adminPool.Close()
	})
	poolConfig := adminPool.Config()
	poolConfig.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err = pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, db.Migrate(ctx, pool))

	gin.SetMode(gin.TestMode)
	cfg := config.Config{
		Port:                  "0",
		DatabaseURL:           dsn,
		JWTSecret:             "test-jwt-secret",
		PaymentWebhookSecret:  testWebhookSecret,
		EvalEnabled:           true,
		DispatchWorkers:       4,
		DispatchPollInterval:  50 * time.Millisecond,
		OfferTimeout:          offerTimeout,
		RiderOfflineAfter:     60 * time.Second,
		DispatchRadiusKm:      5.0,
		BatchingEnabled:       true,
		BatchMaxDetourSeconds: 180,
		SurgeEnabled:          true,
		RateLimitEnabled:      rateLimit,
		WebhookTolerance:      300 * time.Second,
	}

	hub := tracking.NewHub()
	authSvc := auth.NewService(pool, cfg.JWTSecret)
	locStore := location.NewStore(pool, nil, cfg.RiderOfflineAfter, hub)
	ordersSvc := orders.NewService(pool, cfg.PaymentWebhookSecret, cfg.WebhookTolerance, cfg.RiderOfflineAfter)
	dispatchSvc := dispatch.NewService(pool, cfg, locStore, hub)
	ordersSvc.SetHooks(hub, dispatchSvc, locStore, dispatchSvc)
	supportSvc := support.NewService(pool, cfg, ordersSvc, dispatchSvc)
	limiter := api.NewRateLimiter(cfg.RateLimitEnabled)

	router := api.NewRouter(api.Dependencies{
		Config:    cfg,
		Pool:      pool,
		Auth:      authSvc,
		Orders:    ordersSvc,
		Locations: locStore,
		Dispatch:  dispatchSvc,
		Tracking:  hub,
		Support:   supportSvc,
		Limiter:   limiter,
	})

	srv := httptest.NewServer(router)
	t.Cleanup(func() {
		srv.Close()
	})

	return &testHarness{
		pool:     pool,
		cfg:      cfg,
		server:   srv,
		dispatch: dispatchSvc,
		locStore: locStore,
		hub:      hub,
		limiter:  limiter,
	}
}

func doReq(t *testing.T, method, url, token string, headers map[string]string, body any) (*http.Response, []byte) {
	t.Helper()
	var bodyReader *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		bodyReader = bytes.NewReader(b)
	} else {
		bodyReader = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, url, bodyReader)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func signPayload(secret string, ts int64, raw []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(fmt.Sprintf("%d.%s", ts, raw)))
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func TestEndToEndLifecycleContractsAndSSE(t *testing.T) {
	h := setupHarness(t, 30*time.Second, false)
	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()
	go h.dispatch.Run(workerCtx)

	// 1. OpenAPI /docs and /openapi.json
	resp, raw := doReq(t, http.MethodGet, h.server.URL+"/docs", "", nil, nil)
	require.Equal(t, 200, resp.StatusCode)
	require.Contains(t, string(raw), "SwaggerUIBundle")

	resp, raw = doReq(t, http.MethodGet, h.server.URL+"/openapi.json", "", nil, nil)
	require.Equal(t, 200, resp.StatusCode)
	require.Contains(t, string(raw), "/api/orders")

	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/auth/register", "", nil, map[string]any{
		"name": "Operator", "email": "operator@example.com", "password": "test-password", "role": "admin",
	})
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	account := map[string]any{"name": "Customer", "email": "login@example.com", "password": "test-password", "role": "customer"}
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/auth/register", "", nil, account)
	require.Equal(t, 201, resp.StatusCode)
	credentials := map[string]any{"email": account["email"], "password": account["password"]}
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/auth/login", "", nil, credentials)
	require.Equal(t, 200, resp.StatusCode)
	salt := []byte("legacy-test-salt")
	digest := sha256.Sum256(append(salt, []byte("test-password")...))
	legacy := fmt.Sprintf("%x:%x", salt, digest)
	_, upgradeErr := h.pool.Exec(t.Context(), `UPDATE users SET password_hash = $1 WHERE email = $2`, legacy, account["email"])
	require.NoError(t, upgradeErr)
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/auth/login", "", nil, credentials)
	require.Equal(t, 200, resp.StatusCode)
	var upgraded string
	require.NoError(t, h.pool.QueryRow(t.Context(), `SELECT password_hash FROM users WHERE email=$1`, account["email"]).Scan(&upgraded))
	require.True(t, strings.HasPrefix(upgraded, "pbkdf2-sha256-600000:"))

	// 2. Seed eval actors
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders":         2,
		"restaurants":    1,
		"customers":      1,
		"near":           map[string]any{"lat": 12.9716, "lng": 77.5946},
		"rider_capacity": 2,
	})
	require.Equal(t, 200, resp.StatusCode)
	var actors auth.EvalActorsResponse
	require.NoError(t, json.Unmarshal(raw, &actors))
	require.Len(t, actors.Riders, 2)
	require.Len(t, actors.Restaurants, 1)
	require.Len(t, actors.Customers, 1)

	cust := actors.Customers[0]
	rest := actors.Restaurants[0]
	riderNear := actors.Riders[0]
	riderFar := actors.Riders[1]

	// Position riderNear 100m away and riderFar 2km away
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+riderNear.ID+"/location", riderNear.Token, nil, map[string]any{
		"lat": 12.9722, "lng": 77.5946, "speed_mps": 6.5,
	})
	require.Equal(t, 200, resp.StatusCode)
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+riderFar.ID+"/location", riderFar.Token, nil, map[string]any{
		"lat": 12.9900, "lng": 77.5946, "speed_mps": 6.5,
	})
	require.Equal(t, 200, resp.StatusCode)

	// 3. Idempotent order creation
	orderPayload := map[string]any{
		"restaurant_id": rest.ID,
		"items":         []map[string]any{{"name": "Dosa", "quantity": 2, "unit_price": 12500}},
		"total":         25000,
		"dropoff":       map[string]any{"lat": 12.9780, "lng": 77.6000, "address": "MG Road"},
	}
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": "k-1"}, orderPayload)
	require.Equal(t, 201, resp.StatusCode)
	var created domain.Order
	require.NoError(t, json.Unmarshal(raw, &created))
	require.Equal(t, domain.StatusPlaced, created.Status)
	require.Equal(t, int64(25000), created.Total)

	// Identical retry returns same order ID
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": "k-1"}, orderPayload)
	require.Equal(t, 201, resp.StatusCode)
	var replayed domain.Order
	require.NoError(t, json.Unmarshal(raw, &replayed))
	require.Equal(t, created.ID, replayed.ID)

	// Different payload with same key -> 409
	diffPayload := map[string]any{"restaurant_id": rest.ID, "total": 99900}
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": "k-1"}, diffPayload)
	require.Equal(t, 409, resp.StatusCode)
	require.Contains(t, string(raw), "IDEMPOTENCY_CONFLICT")

	// 4. Cannot accept unpaid order
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+created.ID+"/status", rest.Token, nil, map[string]any{"status": "ACCEPTED"})
	require.Equal(t, 409, resp.StatusCode)
	require.Contains(t, string(raw), "PAYMENT_REQUIRED")

	// 5. Payment webhook verification & replay rejection
	whBody, _ := json.Marshal(map[string]any{
		"id":   "evt_test_1",
		"type": "payment.succeeded",
		"data": map[string]any{"order_id": created.ID, "amount": 25000},
	})
	// Forged signature rejected
	forgedReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
	forgedReq.Header.Set("X-Signature", "t=1700000000,v1=deadbeef")
	forgedResp, err := http.DefaultClient.Do(forgedReq)
	require.NoError(t, err)
	forgedResp.Body.Close()
	require.Equal(t, 401, forgedResp.StatusCode)

	// Expired signature (>5 min) rejected
	oldSig := signPayload(testWebhookSecret, time.Now().Add(-10*time.Minute).Unix(), whBody)
	expReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
	expReq.Header.Set("X-Signature", oldSig)
	expResp, err := http.DefaultClient.Do(expReq)
	require.NoError(t, err)
	expResp.Body.Close()
	require.Equal(t, 401, expResp.StatusCode)

	// Valid webhook succeeds
	validSig := signPayload(testWebhookSecret, time.Now().Unix(), whBody)
	okReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
	okReq.Header.Set("X-Signature", validSig)
	okResp, err := http.DefaultClient.Do(okReq)
	require.NoError(t, err)
	okResp.Body.Close()
	require.Equal(t, 200, okResp.StatusCode)

	// Replayed webhook rejected with 409
	replayReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
	replayReq.Header.Set("X-Signature", validSig)
	replayResp, err := http.DefaultClient.Do(replayReq)
	require.NoError(t, err)
	replayResp.Body.Close()
	require.Equal(t, 409, replayResp.StatusCode)

	// 6. Subscribe to SSE tracking BEFORE restaurant accepts & readies
	sseReq, err := http.NewRequest(http.MethodGet, h.server.URL+"/api/orders/"+created.ID+"/track", nil)
	require.NoError(t, err)
	sseReq.Header.Set("Authorization", "Bearer "+cust.Token)
	sseResp, err := http.DefaultClient.Do(sseReq)
	require.NoError(t, err)
	defer sseResp.Body.Close()
	require.Equal(t, 200, sseResp.StatusCode)

	sseEvents := make(chan string, 32)
	go func() {
		scanner := bufio.NewScanner(sseResp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "event:") || strings.HasPrefix(line, "data:") {
				sseEvents <- line
			}
		}
	}()

	// Verify initial snapshot arrives
	select {
	case evLine := <-sseEvents:
		require.Contains(t, evLine, "snapshot")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE snapshot")
	}

	// 7. Illegal skip PLACED -> READY rejected
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+created.ID+"/status", rest.Token, nil, map[string]any{"status": "READY"})
	require.Equal(t, 409, resp.StatusCode)

	// Legal ACCEPTED -> READY
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+created.ID+"/status", rest.Token, nil, map[string]any{"status": "ACCEPTED"})
	require.Equal(t, 200, resp.StatusCode)
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+created.ID+"/status", rest.Token, nil, map[string]any{"status": "READY"})
	require.Equal(t, 200, resp.StatusCode)

	// 8. Nearest rider (riderNear) receives offer within 2 seconds
	var offerID string
	require.Eventually(t, func() bool {
		r, b := doReq(t, http.MethodGet, h.server.URL+"/api/riders/"+riderNear.ID+"/offers", riderNear.Token, nil, nil)
		if r.StatusCode != 200 {
			return false
		}
		var out struct {
			Offers []dispatch.OfferSummary `json:"offers"`
		}
		_ = json.Unmarshal(b, &out)
		if len(out.Offers) == 1 && out.Offers[0].OrderID == created.ID {
			offerID = out.Offers[0].OfferID
			return true
		}
		return false
	}, 3*time.Second, 50*time.Millisecond)

	// Accept offer + idempotent retry
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+riderNear.ID+"/offers/"+offerID+"/accept", riderNear.Token, nil, nil)
	require.Equal(t, 200, resp.StatusCode)
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+riderNear.ID+"/offers/"+offerID+"/accept", riderNear.Token, nil, nil)
	require.Equal(t, 200, resp.StatusCode)

	// Rider moves -> SSE emits rider_location with live ETA
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+riderNear.ID+"/location", riderNear.Token, nil, map[string]any{
		"lat": 12.9718, "lng": 77.5948, "speed_mps": 7.0,
	})
	require.Equal(t, 200, resp.StatusCode)

	sawLocationEvent := false
	deadline := time.After(2 * time.Second)
	for !sawLocationEvent {
		select {
		case line := <-sseEvents:
			if strings.Contains(line, "rider_location") {
				sawLocationEvent = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for SSE rider_location event")
		}
	}

	// 9. AI Support grounded check while READY/assigned
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/support/ask", cust.Token, nil, map[string]any{
		"order_id": created.ID,
		"question": "Where is my order and why is it late?",
	})
	require.Equal(t, 200, resp.StatusCode)
	var supResp support.AskResponse
	require.NoError(t, json.Unmarshal(raw, &supResp))
	require.True(t, supResp.Grounded)
	require.Equal(t, domain.StatusReady, supResp.Status)
	require.NotEmpty(t, supResp.ToolCalls)
	require.Contains(t, supResp.Answer, "READY")

	// 10. PICKED_UP -> DELIVERED
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+created.ID+"/status", riderNear.Token, nil, map[string]any{"status": "PICKED_UP"})
	require.Equal(t, 200, resp.StatusCode)
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+created.ID+"/status", riderNear.Token, nil, map[string]any{"status": "DELIVERED"})
	require.Equal(t, 200, resp.StatusCode)
	var deliv domain.Order
	require.NoError(t, json.Unmarshal(raw, &deliv))
	require.Equal(t, domain.StatusDelivered, deliv.Status)
	require.Nil(t, deliv.RiderLocation, "rider location must not be exposed after DELIVERED")

	// Slot freed after DELIVERED
	var activeClaims int
	err = h.pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM dispatch_claims WHERE rider_id = $1 AND status IN ('OFFERED','ACCEPTED')`, riderNear.ID).Scan(&activeClaims)
	require.NoError(t, err)
	require.Equal(t, 0, activeClaims)
}

func TestDispatchConcurrencyAndCapacityRace(t *testing.T) {
	h := setupHarness(t, 30*time.Second, false)
	ctx := context.Background()

	// Seed 15 riders (capacity 2 = 30 slots), 2 restaurants, 60 orders
	resp, raw := doReq(t, http.MethodPost, h.server.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders":         15,
		"restaurants":    2,
		"customers":      10,
		"near":           map[string]any{"lat": 12.9716, "lng": 77.5946},
		"rider_capacity": 2,
	})
	require.Equal(t, 200, resp.StatusCode)
	var actors auth.EvalActorsResponse
	require.NoError(t, json.Unmarshal(raw, &actors))

	const numOrders = 40
	orderIDs := make([]string, numOrders)
	for i := 0; i < numOrders; i++ {
		cust := actors.Customers[i%len(actors.Customers)]
		rest := actors.Restaurants[i%len(actors.Restaurants)]
		_, oRaw := doReq(t, http.MethodPost, h.server.URL+"/api/orders", cust.Token, map[string]string{
			"Idempotency-Key": fmt.Sprintf("race-order-%d", i),
		}, map[string]any{
			"restaurant_id": rest.ID,
			"total":         18000,
			"dropoff":       map[string]any{"lat": 12.973 + float64(i)*0.0001, "lng": 77.596},
		})
		var o domain.Order
		require.NoError(t, json.Unmarshal(oRaw, &o))
		orderIDs[i] = o.ID

		whBody, _ := json.Marshal(map[string]any{
			"id":   fmt.Sprintf("evt_race_%d", i),
			"type": "payment.succeeded",
			"data": map[string]any{"order_id": o.ID, "amount": 18000},
		})
		whReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
		whReq.Header.Set("X-Signature", signPayload(testWebhookSecret, time.Now().Unix(), whBody))
		whResp, err := http.DefaultClient.Do(whReq)
		require.NoError(t, err)
		whResp.Body.Close()
		require.Equal(t, 200, whResp.StatusCode)

		r, _ := doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o.ID+"/status", rest.Token, nil, map[string]any{"status": "ACCEPTED"})
		require.Equal(t, 200, r.StatusCode)
		r, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o.ID+"/status", rest.Token, nil, map[string]any{"status": "READY"})
		require.Equal(t, 200, r.StatusCode)
	}

	// Race 8 parallel dispatch workers directly + rider offer acceptors + deliveries simultaneously!
	workerCtx, cancelWorkers := context.WithCancel(ctx)
	defer cancelWorkers()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := fmt.Sprintf("race-worker-%d", id)
			for workerCtx.Err() == nil {
				n := h.dispatch.ProcessDueJobs(workerCtx, name, 5)
				if n == 0 {
					time.Sleep(15 * time.Millisecond)
				}
			}
		}(w)
	}

	// Concurrent rider loops polling offers, racing duplicate accepts, picking up, and delivering!
	var deliveredCount atomic.Int32
	for _, rActor := range actors.Riders {
		wg.Add(1)
		go func(r auth.EvalRider) {
			defer wg.Done()
			for workerCtx.Err() == nil && deliveredCount.Load() < numOrders {
				resp, b := doReq(t, http.MethodGet, h.server.URL+"/api/riders/"+r.ID+"/offers", r.Token, nil, nil)
				if resp.StatusCode == 200 {
					var out struct {
						Offers []dispatch.OfferSummary `json:"offers"`
					}
					_ = json.Unmarshal(b, &out)
					for _, off := range out.Offers {
						// Race 2 concurrent accept calls for the exact same offer!
						var accWG sync.WaitGroup
						for k := 0; k < 2; k++ {
							accWG.Add(1)
							go func() {
								defer accWG.Done()
								_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+r.ID+"/offers/"+off.OfferID+"/accept", r.Token, nil, nil)
							}()
						}
						accWG.Wait()

						rPick, _ := doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+off.OrderID+"/status", r.Token, nil, map[string]any{"status": "PICKED_UP"})
						if rPick.StatusCode == 200 {
							rDel, _ := doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+off.OrderID+"/status", r.Token, nil, map[string]any{"status": "DELIVERED"})
							if rDel.StatusCode == 200 {
								deliveredCount.Add(1)
							}
						}
					}
				}
				time.Sleep(25 * time.Millisecond)
			}
		}(rActor)
	}

	require.Eventually(t, func() bool {
		return deliveredCount.Load() == numOrders
	}, 20*time.Second, 50*time.Millisecond)

	cancelWorkers()
	wg.Wait()

	// Assert ZERO double assignments across entire claim history
	var doubleOrders int
	err := h.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT order_id FROM dispatch_claims WHERE status IN ('ACCEPTED', 'COMPLETED') GROUP BY order_id HAVING COUNT(*) > 1
		) sub
	`).Scan(&doubleOrders)
	require.NoError(t, err)
	require.Equal(t, 0, doubleOrders, "must have zero orders assigned to more than one rider")

	// Assert ZERO live claims remaining and ZERO capacity violations
	var overCapacity int
	err = h.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT dc.rider_id
			FROM dispatch_claims dc
			JOIN riders r ON r.id = dc.rider_id
			WHERE dc.status IN ('OFFERED', 'ACCEPTED')
			GROUP BY dc.rider_id, r.capacity
			HAVING COUNT(*) > r.capacity
		) sub
	`).Scan(&overCapacity)
	require.NoError(t, err)
	require.Equal(t, 0, overCapacity)
}

func TestOfferTimeoutEscalationAndLateAccept(t *testing.T) {
	// Short 1-second offer timeout for deterministic test
	h := setupHarness(t, 1*time.Second, false)
	ctx := context.Background()

	resp, raw := doReq(t, http.MethodPost, h.server.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders": 2, "restaurants": 1, "customers": 1,
		"near": map[string]any{"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 1,
	})
	require.Equal(t, 200, resp.StatusCode)
	var actors auth.EvalActorsResponse
	require.NoError(t, json.Unmarshal(raw, &actors))

	r1 := actors.Riders[0]
	r2 := actors.Riders[1]
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]

	// Place r1 closer than r2
	_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+r1.ID+"/location", r1.Token, nil, map[string]any{"lat": 12.9717, "lng": 77.5946})
	_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+r2.ID+"/location", r2.Token, nil, map[string]any{"lat": 12.9740, "lng": 77.5946})

	_, oRaw := doReq(t, http.MethodPost, h.server.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": "timeout-1"}, map[string]any{
		"restaurant_id": rest.ID, "total": 12000,
	})
	var o domain.Order
	require.NoError(t, json.Unmarshal(oRaw, &o))

	whBody, _ := json.Marshal(map[string]any{"id": "evt_to_1", "type": "payment.succeeded", "data": map[string]any{"order_id": o.ID, "amount": 12000}})
	whReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
	whReq.Header.Set("X-Signature", signPayload(testWebhookSecret, time.Now().Unix(), whBody))
	whResp, err := http.DefaultClient.Do(whReq)
	require.NoError(t, err)
	whResp.Body.Close()

	_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o.ID+"/status", rest.Token, nil, map[string]any{"status": "ACCEPTED"})
	_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o.ID+"/status", rest.Token, nil, map[string]any{"status": "READY"})

	// Run single dispatch step -> offers to r1
	n := h.dispatch.ProcessDueJobs(ctx, "test-worker", 5)
	require.Equal(t, 1, n)

	_, b1 := doReq(t, http.MethodGet, h.server.URL+"/api/riders/"+r1.ID+"/offers", r1.Token, nil, nil)
	var out1 struct {
		Offers []dispatch.OfferSummary `json:"offers"`
	}
	require.NoError(t, json.Unmarshal(b1, &out1))
	require.Len(t, out1.Offers, 1)
	expiredOfferID := out1.Offers[0].OfferID

	// Start acceptance before expiry and hold the order lock across the deadline.
	lock, err := h.pool.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(ctx)
	_, err = lock.Exec(ctx, `SELECT id FROM orders WHERE id = $1 FOR UPDATE`, o.ID)
	require.NoError(t, err)
	result := make(chan *domain.AppError, 1)
	go func() {
		_, appErr := h.dispatch.AcceptOffer(ctx, r1.ID, expiredOfferID)
		result <- appErr
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := lock.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&waiting)
		return err == nil && waiting
	}, time.Second, 10*time.Millisecond)
	time.Sleep(1050 * time.Millisecond)
	require.NoError(t, lock.Commit(ctx))
	appErr := <-result
	require.NotNil(t, appErr)
	require.Equal(t, 409, appErr.HTTPStatus)
	require.Equal(t, "OFFER_EXPIRED", appErr.Code)

	// Next dispatch cycle escalates to r2
	h.dispatch.ProcessDueJobs(ctx, "test-worker", 5)
	_, b2 := doReq(t, http.MethodGet, h.server.URL+"/api/riders/"+r2.ID+"/offers", r2.Token, nil, nil)
	var out2 struct {
		Offers []dispatch.OfferSummary `json:"offers"`
	}
	require.NoError(t, json.Unmarshal(b2, &out2))
	require.Len(t, out2.Offers, 1)
	require.Equal(t, o.ID, out2.Offers[0].OrderID)

	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+r2.ID+"/offers/"+out2.Offers[0].OfferID+"/accept", r2.Token, nil, nil)
	require.Equal(t, 200, resp.StatusCode)
}

func TestOfflineRiderDetectionCancellationAndBonuses(t *testing.T) {
	h := setupHarness(t, 30*time.Second, true)
	ctx := context.Background()

	// Configure tight rate limit for one test category to verify 429 behavior
	h.limiter.SetRule("support_ask", api.RateLimitRule{RatePerSec: 1, Burst: 2})

	resp, raw := doReq(t, http.MethodPost, h.server.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders": 2, "restaurants": 1, "customers": 2,
		"near": map[string]any{"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2,
	})
	require.Equal(t, 200, resp.StatusCode)
	var actors auth.EvalActorsResponse
	require.NoError(t, json.Unmarshal(raw, &actors))

	rSilent := actors.Riders[0]
	rActive := actors.Riders[1]
	rest := actors.Restaurants[0]
	c1 := actors.Customers[0]
	c2 := actors.Customers[1]

	// Out-of-order older timestamp is rejected without regressing authoritative latest sample
	staleTs := time.Now().UTC().Add(-75 * time.Second)
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+rSilent.ID+"/location", rSilent.Token, nil, map[string]any{
		"lat": 12.9716, "lng": 77.5946, "timestamp": staleTs,
	})
	require.Equal(t, 200, resp.StatusCode)
	require.Contains(t, string(raw), `"accepted":false`)

	// Simulate 75s of silence on rSilent and run offline sweeper -> rider goes offline
	_, err := h.pool.Exec(ctx, `UPDATE rider_locations SET last_seen_at = $2, sample_at = $2 WHERE rider_id = $1`, rSilent.ID, staleTs)
	require.NoError(t, err)
	swept, err := h.locStore.SweepOfflineRiders(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, swept)

	// Mark rActive fresh near restaurant
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/riders/"+rActive.ID+"/location", rActive.Token, nil, map[string]any{
		"lat": 12.9720, "lng": 77.5948, "speed_mps": 6.5,
	})
	require.Equal(t, 200, resp.StatusCode)

	// Create 2 orders at the SAME restaurant with nearby dropoffs -> tests same-restaurant batching bonus!
	makePaidReadyOrder := func(cust auth.EvalActor, key string, dropLat, dropLng float64) domain.Order {
		_, oRaw := doReq(t, http.MethodPost, h.server.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": key}, map[string]any{
			"restaurant_id": rest.ID, "total": 20000,
			"dropoff": map[string]any{"lat": dropLat, "lng": dropLng},
		})
		var o domain.Order
		require.NoError(t, json.Unmarshal(oRaw, &o))
		whBody, _ := json.Marshal(map[string]any{"id": "evt_" + uuid.NewString(), "type": "payment.succeeded", "data": map[string]any{"order_id": o.ID, "amount": 20000}})
		whReq, _ := http.NewRequest(http.MethodPost, h.server.URL+"/api/payments/webhook", bytes.NewReader(whBody))
		whReq.Header.Set("X-Signature", signPayload(testWebhookSecret, time.Now().Unix(), whBody))
		whResp, err := http.DefaultClient.Do(whReq)
		require.NoError(t, err)
		whResp.Body.Close()
		require.Equal(t, 200, whResp.StatusCode)
		_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o.ID+"/status", rest.Token, nil, map[string]any{"status": "ACCEPTED"})
		_, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o.ID+"/status", rest.Token, nil, map[string]any{"status": "READY"})
		return o
	}

	o1 := makePaidReadyOrder(c1, "batch-1", 12.9760, 77.5980)
	o2 := makePaidReadyOrder(c2, "batch-2", 12.9762, 77.5982)

	h.dispatch.ProcessDueJobs(ctx, "batch-worker", 10)

	// Silent rider must get ZERO offers; active rider gets BOTH (batched!)
	_, bSilent := doReq(t, http.MethodGet, h.server.URL+"/api/riders/"+rSilent.ID+"/offers", rSilent.Token, nil, nil)
	var silentOut struct {
		Offers []dispatch.OfferSummary `json:"offers"`
	}
	require.NoError(t, json.Unmarshal(bSilent, &silentOut))
	require.Empty(t, silentOut.Offers)

	_, bActive := doReq(t, http.MethodGet, h.server.URL+"/api/riders/"+rActive.ID+"/offers", rActive.Token, nil, nil)
	var activeOut struct {
		Offers []dispatch.OfferSummary `json:"offers"`
	}
	require.NoError(t, json.Unmarshal(bActive, &activeOut))
	require.Len(t, activeOut.Offers, 2)
	require.True(t, activeOut.Offers[0].Batched || activeOut.Offers[1].Batched, "expected second offer to be batched onto same-restaurant route")

	// Restaurant cancels o2 -> revokes claim and records REFUND_PENDING
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+o2.ID+"/status", rest.Token, nil, map[string]any{
		"status": "CANCELLED", "reason": "item unavailable",
	})
	require.Equal(t, 200, resp.StatusCode)
	var cancelled domain.Order
	require.NoError(t, json.Unmarshal(raw, &cancelled))
	require.Equal(t, domain.StatusCancelled, cancelled.Status)
	require.Equal(t, domain.PaymentRefundPending, cancelled.PaymentStatus)

	var refundCount int
	err = h.pool.QueryRow(ctx, `SELECT COUNT(*) FROM refunds WHERE order_id = $1 AND status = 'PENDING'`, o2.ID).Scan(&refundCount)
	require.NoError(t, err)
	require.Equal(t, 1, refundCount)

	// A delayed provider success after customer cancellation must leave one refund obligation.
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/orders", c1.Token, map[string]string{"Idempotency-Key": "cancel-before-payment"}, map[string]any{
		"restaurant_id": rest.ID, "total": 12000,
	})
	require.Equal(t, 201, resp.StatusCode)
	var late domain.Order
	require.NoError(t, json.Unmarshal(raw, &late))
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/orders/"+late.ID+"/status", c1.Token, nil, map[string]any{"status": "CANCELLED"})
	require.Equal(t, 200, resp.StatusCode)
	event := map[string]any{"id": "evt_late", "type": "payment.succeeded", "data": map[string]any{"order_id": late.ID, "amount": late.Total}}
	body, err := json.Marshal(event)
	require.NoError(t, err)
	headers := map[string]string{"X-Signature": signPayload(testWebhookSecret, time.Now().Unix(), body)}
	resp, raw = doReq(t, http.MethodPost, h.server.URL+"/api/payments/webhook", "", headers, event)
	require.Equal(t, 200, resp.StatusCode, string(raw))
	var receipt struct {
		Order domain.Order `json:"order"`
	}
	require.NoError(t, json.Unmarshal(raw, &receipt))
	require.Equal(t, domain.StatusCancelled, receipt.Order.Status)
	require.Equal(t, domain.PaymentRefundPending, receipt.Order.PaymentStatus)
	resp, _ = doReq(t, http.MethodPost, h.server.URL+"/api/payments/webhook", "", headers, event)
	require.Equal(t, 409, resp.StatusCode)
	require.NoError(t, h.pool.QueryRow(ctx, `SELECT COUNT(*) FROM refunds WHERE order_id = $1`, late.ID).Scan(&refundCount))
	require.Equal(t, 1, refundCount)

	// Rate limit test on /api/support/ask (burst=2)
	for i := 0; i < 2; i++ {
		r, _ := doReq(t, http.MethodPost, h.server.URL+"/api/support/ask", c1.Token, nil, map[string]any{
			"order_id": o1.ID, "question": "Where is my order?",
		})
		require.Equal(t, 200, r.StatusCode)
	}
	r429, raw429 := doReq(t, http.MethodPost, h.server.URL+"/api/support/ask", c1.Token, nil, map[string]any{
		"order_id": o1.ID, "question": "Where is my order?",
	})
	require.Equal(t, 429, r429.StatusCode)
	require.Contains(t, string(raw429), "RATE_LIMITED")
}
