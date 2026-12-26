package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

const swaggerHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Tomato API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
  <style>body { margin: 0; background: #fafafa; }</style>
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function() {
      SwaggerUIBundle({
        url: '/openapi.json',
        dom_id: '#swagger-ui',
        presets: [SwaggerUIBundle.presets.apis, SwaggerUIBundle.SwaggerUIStandalonePreset],
        layout: 'BaseLayout'
      });
    };
  </script>
</body>
</html>`

// ServeDocs renders Swagger UI at GET /docs.
func ServeDocs(c *gin.Context) {
	c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(swaggerHTML))
}

// ServeOpenAPI returns the OpenAPI 3.0.3 JSON specification at GET /openapi.json.
func ServeOpenAPI(c *gin.Context) {
	c.JSON(http.StatusOK, openAPISpec())
}

func openAPISpec() map[string]any {
	errResp := map[string]any{
		"description": "Consistent Tomato API error response",
		"content": map[string]any{
			"application/json": map[string]any{
				"schema": map[string]any{"$ref": "#/components/schemas/ErrorResponse"},
			},
		},
	}

	bearerAuth := []map[string]any{{"BearerAuth": []string{}}}

	return map[string]any{
		"openapi": "3.0.3",
		"info": map[string]any{
			"title":   "Tomato Real-Time Food Delivery Dispatch API",
			"version": "1.0.0",
			"description": "Tomato backend API for city-scale order orchestration, idempotent payments, async rider dispatch, high-frequency GPS ingestion, realtime SSE tracking, and tool-grounded AI support.\n\n" +
				"### Conventions\n" +
				"- **Currency**: All monetary amounts (`total`, `unit_price`, `amount`) are integers in minor currency units (e.g., paise/cents: `35000` = 350.00).\n" +
				"- **Idempotency**: `POST /api/orders` requires `Idempotency-Key`. Identical retries return the original order; payload mismatches return `409 IDEMPOTENCY_CONFLICT`.\n" +
				"- **Cancellation Policy**: Customers can cancel while `PLACED`. Restaurants and admins can cancel before `PICKED_UP` (`PLACED`, `ACCEPTED`, `READY`). Paid cancellations record a pending refund atomically.\n" +
				"- **Error Codes**: `UNAUTHORIZED`, `FORBIDDEN`, `VALIDATION_ERROR`, `IDEMPOTENCY_CONFLICT`, `INVALID_STATE_TRANSITION`, `PAYMENT_REQUIRED`, `INVALID_SIGNATURE`, `SIGNATURE_EXPIRED`, `DUPLICATE_PAYMENT_EVENT`, `OFFER_EXPIRED`, `CAPACITY_EXCEEDED`, `RATE_LIMITED`.",
		},
		"servers": []map[string]any{
			{"url": "/", "description": "Current server"},
		},
		"components": map[string]any{
			"securitySchemes": map[string]any{
				"BearerAuth": map[string]any{
					"type":         "http",
					"scheme":       "bearer",
					"bearerFormat": "JWT",
				},
			},
			"schemas": map[string]any{
				"ErrorResponse": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"error": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"code":    map[string]any{"type": "string", "example": "INVALID_STATE_TRANSITION"},
								"message": map[string]any{"type": "string", "example": "Order cannot be accepted before payment succeeds"},
								"details": map[string]any{"type": "object"},
							},
							"required": []string{"code", "message"},
						},
					},
				},
				"GeoPoint": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"lat":     map[string]any{"type": "number", "example": 12.9716},
						"lng":     map[string]any{"type": "number", "example": 77.5946},
						"address": map[string]any{"type": "string", "example": "100 MG Road"},
					},
					"required": []string{"lat", "lng"},
				},
				"OrderItem": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"item_id":    map[string]any{"type": "string", "example": "item-1"},
						"name":       map[string]any{"type": "string", "example": "Masala Dosa"},
						"quantity":   map[string]any{"type": "integer", "example": 2},
						"unit_price": map[string]any{"type": "integer", "format": "int64", "example": 15000},
					},
				},
				"Order": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"id":                   map[string]any{"type": "string", "format": "uuid"},
						"customer_id":          map[string]any{"type": "string", "format": "uuid"},
						"restaurant_id":        map[string]any{"type": "string", "format": "uuid"},
						"rider_id":             map[string]any{"type": "string", "format": "uuid", "nullable": true},
						"status":               map[string]any{"type": "string", "enum": []string{"PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"}},
						"payment_status":       map[string]any{"type": "string", "enum": []string{"PENDING", "PAID", "REFUND_PENDING", "REFUNDED"}},
						"total":                map[string]any{"type": "integer", "format": "int64", "example": 30000},
						"eta_seconds":          map[string]any{"type": "integer", "nullable": true, "example": 480},
						"eta_quality":          map[string]any{"type": "string", "example": "LIVE"},
						"surge_multiplier":     map[string]any{"type": "number", "example": 1.0},
						"promised_eta_seconds": map[string]any{"type": "integer", "example": 1800},
						"version":              map[string]any{"type": "integer", "format": "int64"},
						"as_of":                map[string]any{"type": "string", "format": "date-time"},
					},
					"required": []string{"id", "status", "total"},
				},
			},
		},
		"paths": map[string]any{
			"/health": map[string]any{
				"get": map[string]any{
					"summary":   "Service health check",
					"responses": map[string]any{"200": map[string]any{"description": "Healthy"}},
				},
			},
			"/api/auth/register": map[string]any{
				"post": map[string]any{
					"summary": "Register user actor and issue JWT",
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{"name": "Asha", "email": "asha@example.com", "password": "secret123", "role": "customer"},
							},
						},
					},
					"responses": map[string]any{"201": map[string]any{"description": "Created"}, "400": errResp, "409": errResp},
				},
			},
			"/api/auth/login": map[string]any{
				"post": map[string]any{
					"summary": "Authenticate user and obtain JWT",
					"responses": map[string]any{"200": map[string]any{"description": "OK"}, "401": errResp},
				},
			},
			"/api/eval/actors": map[string]any{
				"post": map[string]any{
					"summary": "Seed evaluation actors (enabled via EVAL_ENABLED=true)",
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{"riders": 5, "restaurants": 2, "customers": 3, "near": map[string]any{"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
							},
						},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Seeded actors and JWTs"}, "400": errResp},
				},
			},
			"/api/orders": map[string]any{
				"post": map[string]any{
					"summary":  "Create an order idempotently",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "Idempotency-Key", "in": "header", "required": true, "schema": map[string]any{"type": "string"}},
					},
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{
									"restaurant_id": "11111111-1111-1111-1111-111111111111",
									"items":         []map[string]any{{"name": "Paneer Wrap", "quantity": 2, "unit_price": 15000}},
									"total":         30000,
									"dropoff":       map[string]any{"lat": 12.978, "lng": 77.601, "address": "Indiranagar"},
								},
							},
						},
					},
					"responses": map[string]any{
						"201": map[string]any{"description": "Order created", "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/Order"}}}},
						"400": errResp,
						"409": errResp,
					},
				},
			},
			"/api/orders/{id}": map[string]any{
				"get": map[string]any{
					"summary":  "Get authoritative order status, ETA, and active rider location",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "id", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "Order details", "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/Order"}}}},
						"403": errResp,
						"404": errResp,
					},
				},
			},
			"/api/orders/{id}/status": map[string]any{
				"post": map[string]any{
					"summary":  "Transition order state (PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED / CANCELLED)",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "id", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
						{"name": "Idempotency-Key", "in": "header", "required": false, "schema": map[string]any{"type": "string"}},
					},
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{"status": "ACCEPTED"},
							},
						},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Updated order"}, "403": errResp, "409": errResp},
				},
			},
			"/api/orders/{id}/track": map[string]any{
				"get": map[string]any{
					"summary":  "Subscribe to live order status, rider position, and ETA updates via SSE",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "id", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
						{"name": "Last-Event-ID", "in": "header", "required": false, "schema": map[string]any{"type": "string"}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "Server-Sent Events stream (text/event-stream)"},
						"403": errResp,
					},
				},
			},
			"/api/riders/{id}/location": map[string]any{
				"post": map[string]any{
					"summary":  "Ingest rider GPS ping (expected every 5s; silent >60s marks rider offline)",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "id", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
					},
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{"lat": 12.9721, "lng": 77.5950, "speed_mps": 6.5},
							},
						},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Ping ingested"}, "400": errResp, "403": errResp},
				},
			},
			"/api/riders/{id}/offers": map[string]any{
				"get": map[string]any{
					"summary":  "List active dispatch offers for a rider",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "id", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Active offers list"}, "403": errResp},
				},
			},
			"/api/riders/{id}/offers/{offerId}/accept": map[string]any{
				"post": map[string]any{
					"summary":  "Accept an active dispatch offer before its 30s deadline",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "id", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
						{"name": "offerId", "in": "path", "required": true, "schema": map[string]any{"type": "string", "format": "uuid"}},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Offer accepted"}, "409": errResp},
				},
			},
			"/api/payments/webhook": map[string]any{
				"post": map[string]any{
					"summary": "Verify signed payment webhook (HMAC-SHA256) and process idempotently",
					"parameters": []map[string]any{
						{"name": "X-Signature", "in": "header", "required": true, "schema": map[string]any{"type": "string", "example": "t=1700000000,v1=<hex>"}},
					},
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{"id": "evt_123", "type": "payment.succeeded", "data": map[string]any{"order_id": "11111111-1111-1111-1111-111111111111", "amount": 30000}},
							},
						},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Payment verified and applied"}, "401": errResp, "409": errResp},
				},
			},
			"/api/support/ask": map[string]any{
				"post": map[string]any{
					"summary":  "Ask AI support about order status and delay reasons using grounded tool calls",
					"security": bearerAuth,
					"requestBody": map[string]any{
						"required": true,
						"content": map[string]any{
							"application/json": map[string]any{
								"example": map[string]any{"order_id": "11111111-1111-1111-1111-111111111111", "question": "Where is my order and why is it late?"},
							},
						},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Grounded answer and tool trace"}, "403": errResp, "404": errResp},
				},
			},
			"/api/ops/delays": map[string]any{
				"get": map[string]any{
					"summary":   "List operational delay classifications across active orders (admin)",
					"security":  bearerAuth,
					"responses": map[string]any{"200": map[string]any{"description": "Delay classifications"}, "403": errResp},
				},
			},
			"/api/ops/surge": map[string]any{
				"get": map[string]any{
					"summary":  "Inspect real-time demand-to-supply surge multiplier around coordinates",
					"security": bearerAuth,
					"parameters": []map[string]any{
						{"name": "lat", "in": "query", "required": true, "schema": map[string]any{"type": "number"}},
						{"name": "lng", "in": "query", "required": true, "schema": map[string]any{"type": "number"}},
					},
					"responses": map[string]any{"200": map[string]any{"description": "Surge snapshot"}},
				},
			},
		},
	}
}
