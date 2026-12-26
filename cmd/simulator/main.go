package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type evalActorsResp struct {
	Riders []struct {
		ID       string `json:"id"`
		Token    string `json:"token"`
		Capacity int    `json:"capacity"`
	} `json:"riders"`
	Restaurants []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"restaurants"`
	Customers []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"customers"`
}

func main() {
	baseURL := flag.String("url", "http://127.0.0.1:8080", "Tomato API base URL")
	numRiders := flag.Int("riders", 100, "Number of moving riders")
	numOrders := flag.Int("orders", 200, "Number of orders to generate")
	numRestaurants := flag.Int("restaurants", 10, "Number of restaurants")
	numCustomers := flag.Int("customers", 100, "Number of customers")
	riderCap := flag.Int("capacity", 2, "Rider carrying capacity")
	duration := flag.Duration("duration", 90*time.Second, "Maximum simulator run duration")
	webhookSecret := flag.String("webhook-secret", envOr("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"), "Payment webhook HMAC secret")
	centerLat := flag.Float64("lat", 12.9716, "City center latitude")
	centerLng := flag.Float64("lng", 77.5946, "City center longitude")
	flag.Parse()

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        300,
			MaxIdleConnsPerHost: 300,
		},
	}

	log.Printf("Seeding %d riders, %d restaurants, %d customers near (%.4f, %.4f)...",
		*numRiders, *numRestaurants, *numCustomers, *centerLat, *centerLng)

	seedBody, _ := json.Marshal(map[string]any{
		"riders":         *numRiders,
		"restaurants":    *numRestaurants,
		"customers":      *numCustomers,
		"near":           map[string]any{"lat": *centerLat, "lng": *centerLng},
		"rider_capacity": *riderCap,
	})
	resp, err := client.Post(*baseURL+"/api/eval/actors", "application/json", bytes.NewReader(seedBody))
	if err != nil {
		log.Fatalf("failed to seed actors: %v", err)
	}
	var actors evalActorsResp
	if err := json.NewDecoder(resp.Body).Decode(&actors); err != nil {
		resp.Body.Close()
		log.Fatalf("failed to decode eval actors: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		log.Fatalf("seed actors returned HTTP %d", resp.StatusCode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	var (
		placedCount    atomic.Int64
		readyCount     atomic.Int64
		acceptedOffers atomic.Int64
		deliveredCount atomic.Int64
		errorCount     atomic.Int64
		pingCount      atomic.Int64

		latMu      sync.Mutex
		offerLats  []float64
		readyTimes sync.Map // orderID -> time.Time
		assignedBy sync.Map // orderID -> riderID
		doubleAssn atomic.Int64
	)

	startTime := time.Now()
	var wg sync.WaitGroup

	// Start moving rider workers (ping every 5s, poll offers, accept, pickup, deliver)
	for i, r := range actors.Riders {
		wg.Add(1)
		go func(idx int, riderID, token string) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(idx)))
			angle := rng.Float64() * 2 * math.Pi
			lat := *centerLat + (rng.Float64()-0.5)*0.02
			lng := *centerLng + (rng.Float64()-0.5)*0.02

			pingTicker := time.NewTicker(5 * time.Second)
			pollTicker := time.NewTicker(350 * time.Millisecond)
			defer pingTicker.Stop()
			defer pollTicker.Stop()

			sendPing := func() {
				angle += (rng.Float64() - 0.5) * 0.4
				lat += math.Sin(angle) * 0.0003
				lng += math.Cos(angle) * 0.0003
				code, _ := postJSON(ctx, client, fmt.Sprintf("%s/api/riders/%s/location", *baseURL, riderID), token, nil, map[string]any{
					"lat": lat, "lng": lng, "speed_mps": 6.5,
				})
				if code == 200 {
					pingCount.Add(1)
				}
			}

			sendPing()

			for {
				if deliveredCount.Load() >= int64(*numOrders) {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-pingTicker.C:
					sendPing()
				case <-pollTicker.C:
					code, body := getJSON(ctx, client, fmt.Sprintf("%s/api/riders/%s/offers", *baseURL, riderID), token)
					if code != 200 {
						continue
					}
					var offResp struct {
						Offers []struct {
							OfferID string `json:"offer_id"`
							OrderID string `json:"order_id"`
						} `json:"offers"`
					}
					if json.Unmarshal(body, &offResp) != nil {
						continue
					}
					for _, off := range offResp.Offers {
						acode, _ := postJSON(ctx, client, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", *baseURL, riderID, off.OfferID), token, nil, nil)
						if acode != 200 {
							continue
						}
						if prev, loaded := assignedBy.LoadOrStore(off.OrderID, riderID); loaded && prev.(string) != riderID {
							doubleAssn.Add(1)
						}
						acceptedOffers.Add(1)
						if tVal, ok := readyTimes.Load(off.OrderID); ok {
							latMs := float64(time.Since(tVal.(time.Time)).Milliseconds())
							latMu.Lock()
							offerLats = append(offerLats, latMs)
							latMu.Unlock()
						}

						// Simulate short pickup + delivery leg
						go func(oid string) {
							time.Sleep(150 * time.Millisecond)
							pcode, _ := postJSON(ctx, client, fmt.Sprintf("%s/api/orders/%s/status", *baseURL, oid), token, nil, map[string]any{"status": "PICKED_UP"})
							if pcode == 200 {
								time.Sleep(250 * time.Millisecond)
								dcode, _ := postJSON(ctx, client, fmt.Sprintf("%s/api/orders/%s/status", *baseURL, oid), token, nil, map[string]any{"status": "DELIVERED"})
								if dcode == 200 {
									deliveredCount.Add(1)
								}
							}
						}(off.OrderID)
					}
				}
			}
		}(i, r.ID, r.Token)
	}

	// Order generator workers pacing orders smoothly
	orderJobs := make(chan int, *numOrders)
	for i := 0; i < *numOrders; i++ {
		orderJobs <- i
	}
	close(orderJobs)

	numOrderWorkers := 16
	for w := 0; w < numOrderWorkers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerIdx*97)))
			for i := range orderJobs {
				if ctx.Err() != nil {
					return
				}
				cust := actors.Customers[i%len(actors.Customers)]
				rest := actors.Restaurants[i%len(actors.Restaurants)]
				total := int64(15000 + (i%5)*5000)
				dropLat := *centerLat + (rng.Float64()-0.5)*0.02
				dropLng := *centerLng + (rng.Float64()-0.5)*0.02

				code, raw := postJSON(ctx, client, *baseURL+"/api/orders", cust.Token, map[string]string{
					"Idempotency-Key": fmt.Sprintf("sim-%d-%d", startTime.UnixNano(), i),
				}, map[string]any{
					"restaurant_id": rest.ID,
					"total":         total,
					"dropoff":       map[string]any{"lat": dropLat, "lng": dropLng},
				})
				if code != 201 {
					errorCount.Add(1)
					continue
				}
				var ord struct {
					ID string `json:"id"`
				}
				if json.Unmarshal(raw, &ord) != nil {
					errorCount.Add(1)
					continue
				}
				placedCount.Add(1)

				whBody, _ := json.Marshal(map[string]any{
					"id":   fmt.Sprintf("sim_evt_%d_%d", startTime.UnixNano(), i),
					"type": "payment.succeeded",
					"data": map[string]any{"order_id": ord.ID, "amount": total},
				})
				whReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, *baseURL+"/api/payments/webhook", bytes.NewReader(whBody))
				whReq.Header.Set("Content-Type", "application/json")
				whReq.Header.Set("X-Signature", signWebhook(*webhookSecret, time.Now().Unix(), whBody))
				whResp, err := client.Do(whReq)
				if err != nil || whResp.StatusCode != 200 {
					if whResp != nil {
						whResp.Body.Close()
					}
					errorCount.Add(1)
					continue
				}
				whResp.Body.Close()

				acode, _ := postJSON(ctx, client, fmt.Sprintf("%s/api/orders/%s/status", *baseURL, ord.ID), rest.Token, nil, map[string]any{"status": "ACCEPTED"})
				if acode != 200 {
					errorCount.Add(1)
					continue
				}
				readyTimes.Store(ord.ID, time.Now())
				rcode, _ := postJSON(ctx, client, fmt.Sprintf("%s/api/orders/%s/status", *baseURL, ord.ID), rest.Token, nil, map[string]any{"status": "READY"})
				if rcode != 200 {
					errorCount.Add(1)
					continue
				}
				readyCount.Add(1)
				time.Sleep(50 * time.Millisecond)
			}
		}(w)
	}

	wg.Wait()
	elapsed := time.Since(startTime)

	sort.Float64s(offerLats)
	p50, p95 := 0.0, 0.0
	if len(offerLats) > 0 {
		p50 = offerLats[len(offerLats)/2]
		p95 = offerLats[int(float64(len(offerLats))*0.95)]
	}

	fmt.Printf("\n=== Tomato Simulator Report ===\n")
	fmt.Printf("Elapsed:             %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Riders:              %d (pings sent: %d)\n", *numRiders, pingCount.Load())
	fmt.Printf("Orders placed:       %d / %d\n", placedCount.Load(), *numOrders)
	fmt.Printf("Orders READY:        %d\n", readyCount.Load())
	fmt.Printf("Offers accepted:     %d\n", acceptedOffers.Load())
	fmt.Printf("Orders DELIVERED:    %d\n", deliveredCount.Load())
	fmt.Printf("Double assignments:  %d\n", doubleAssn.Load())
	fmt.Printf("Errors:              %d\n", errorCount.Load())
	fmt.Printf("READY->Accept p50:   %.0f ms\n", p50)
	fmt.Printf("READY->Accept p95:   %.0f ms\n", p95)

	if doubleAssn.Load() > 0 || errorCount.Load() > 0 {
		os.Exit(1)
	}
}

func postJSON(ctx context.Context, client *http.Client, url, token string, headers map[string]string, body any) (int, []byte) {
	var b []byte
	if body != nil {
		b, _ = json.Marshal(body)
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

func getJSON(ctx context.Context, client *http.Client, url, token string) (int, []byte) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

func signWebhook(secret string, ts int64, raw []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(fmt.Sprintf("%d.%s", ts, raw)))
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
