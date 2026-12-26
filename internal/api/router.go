package api

import (
	"io"
	"net/http"
	"strconv"

	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/config"
	"github.com/Dev-OSAbhi/Tomato/internal/dispatch"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/location"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
	"github.com/Dev-OSAbhi/Tomato/internal/support"
	"github.com/Dev-OSAbhi/Tomato/internal/tracking"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// Dependencies bundles all services required to wire the HTTP router.
type Dependencies struct {
	Config    config.Config
	Pool      *pgxpool.Pool
	Redis     *redis.Client
	Auth      *auth.Service
	Orders    *orders.Service
	Locations *location.Store
	Dispatch  *dispatch.Service
	Tracking  *tracking.Hub
	Support   *support.Service
	Limiter   *RateLimiter
}

// NewRouter constructs the Gin engine with all required routes, auth, validation, rate limiting, and docs.
func NewRouter(d Dependencies) *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery())

	r.NoRoute(func(c *gin.Context) {
		WriteError(c, domain.NewAppError(http.StatusNotFound, "NOT_FOUND", "route not found"))
	})

	r.GET("/health", func(c *gin.Context) {
		dbOK := d.Pool.Ping(c.Request.Context()) == nil
		redisStatus := "disabled"
		if d.Redis != nil {
			if d.Redis.Ping(c.Request.Context()).Err() == nil {
				redisStatus = "ok"
			} else {
				redisStatus = "degraded"
			}
		}
		statusCode := http.StatusOK
		if !dbOK {
			statusCode = http.StatusServiceUnavailable
		}
		c.JSON(statusCode, gin.H{
			"status":             map[bool]string{true: "ok", false: "degraded"}[dbOK],
			"database":           dbOK,
			"redis":              redisStatus,
			"sse_subscribers":    d.Tracking.ActiveSubscriberCount(),
			"eval_enabled":       d.Config.EvalEnabled,
			"batching_enabled":   d.Config.BatchingEnabled,
			"surge_enabled":      d.Config.SurgeEnabled,
			"rate_limit_enabled": d.Config.RateLimitEnabled,
		})
	})

	r.GET("/docs", ServeDocs)
	r.GET("/openapi.json", ServeOpenAPI)

	apiGroup := r.Group("/api")

	// Public auth routes
	authGroup := apiGroup.Group("/auth")
	{
		authGroup.POST("/register", func(c *gin.Context) {
			var req auth.RegisterInput
			if appErr := BindJSON(c, &req); appErr != nil {
				WriteError(c, appErr)
				return
			}
			res, appErr := d.Auth.Register(c.Request.Context(), req)
			if appErr != nil {
				WriteError(c, appErr)
				return
			}
			c.JSON(http.StatusCreated, res)
		})
		authGroup.POST("/login", func(c *gin.Context) {
			var req struct {
				Email    string `json:"email"`
				Password string `json:"password"`
			}
			if appErr := BindJSON(c, &req); appErr != nil {
				WriteError(c, appErr)
				return
			}
			res, appErr := d.Auth.Login(c.Request.Context(), req.Email, req.Password)
			if appErr != nil {
				WriteError(c, appErr)
				return
			}
			c.JSON(http.StatusOK, res)
		})
	}

	// Eval test hook (strictly controlled by EVAL_ENABLED)
	apiGroup.POST("/eval/actors", d.Limiter.Middleware("eval_actors"), func(c *gin.Context) {
		if !d.Config.EvalEnabled {
			WriteError(c, domain.NewAppError(http.StatusForbidden, "EVAL_DISABLED", "eval actor seeding is disabled on this deployment"))
			return
		}
		var req auth.EvalActorsRequest
		if appErr := BindJSON(c, &req); appErr != nil {
			WriteError(c, appErr)
			return
		}
		res, appErr := d.Auth.SeedEvalActors(c.Request.Context(), req)
		if appErr != nil {
			WriteError(c, appErr)
			return
		}
		c.JSON(http.StatusOK, res)
	})

	// Signed payment webhook (no JWT; authenticated via HMAC X-Signature)
	apiGroup.POST("/payments/webhook", func(c *gin.Context) {
		rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
		if err != nil {
			WriteError(c, domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "failed to read webhook body"))
			return
		}
		sigHeader := c.GetHeader("X-Signature")
		order, appErr := d.Orders.ProcessPaymentWebhook(c.Request.Context(), sigHeader, rawBody)
		if appErr != nil {
			WriteError(c, appErr)
			return
		}
		c.JSON(http.StatusOK, gin.H{"received": true, "order": order})
	})

	// Authenticated routes
	authed := apiGroup.Group("")
	authed.Use(auth.Middleware(d.Config.JWTSecret))
	{
		// Orders
		authed.POST("/orders",
			auth.RequireRoles(domain.RoleCustomer, domain.RoleAdmin),
			d.Limiter.Middleware("order_create"),
			func(c *gin.Context) {
				actor := auth.CurrentActor(c)
				var req orders.CreateOrderRequest
				if appErr := BindJSON(c, &req); appErr != nil {
					WriteError(c, appErr)
					return
				}
				idemKey := c.GetHeader("Idempotency-Key")
				order, statusCode, replayed, appErr := d.Orders.CreateOrder(c.Request.Context(), actor, idemKey, req)
				if appErr != nil {
					WriteError(c, appErr)
					return
				}
				if replayed {
					c.Header("Idempotency-Replayed", "true")
				}
				c.JSON(statusCode, order)
			},
		)

		authed.GET("/orders/:id", func(c *gin.Context) {
			actor := auth.CurrentActor(c)
			order, appErr := d.Orders.AuthorizeAndGetOrder(c.Request.Context(), actor, c.Param("id"))
			if appErr != nil {
				WriteError(c, appErr)
				return
			}
			c.JSON(http.StatusOK, order)
		})

		authed.POST("/orders/:id/status", func(c *gin.Context) {
			actor := auth.CurrentActor(c)
			var req orders.TransitionStatusRequest
			if appErr := BindJSON(c, &req); appErr != nil {
				WriteError(c, appErr)
				return
			}
			opKey := c.GetHeader("Idempotency-Key")
			order, appErr := d.Orders.TransitionStatus(c.Request.Context(), actor, c.Param("id"), req.Status, req.Reason, opKey)
			if appErr != nil {
				WriteError(c, appErr)
				return
			}
			c.JSON(http.StatusOK, order)
		})

		authed.GET("/orders/:id/track",
			d.Limiter.Middleware("tracking_sse"),
			tracking.StreamOrderHandler(d.Tracking, d.Orders, d.Pool),
		)

		// Riders
		authed.POST("/riders/:id/location",
			auth.RequireRoles(domain.RoleRider, domain.RoleAdmin),
			d.Limiter.Middleware("location_ping"),
			func(c *gin.Context) {
				actor := auth.CurrentActor(c)
				riderID := c.Param("id")
				if actor.Role == domain.RoleRider && actor.ID != riderID {
					WriteError(c, domain.NewAppError(http.StatusForbidden, "FORBIDDEN", "rider can only update their own location"))
					return
				}
				var req location.UpdateInput
				if appErr := BindJSON(c, &req); appErr != nil {
					WriteError(c, appErr)
					return
				}
				res, appErr := d.Locations.UpdateLocation(c.Request.Context(), riderID, req)
				if appErr != nil {
					WriteError(c, appErr)
					return
				}
				c.JSON(http.StatusOK, res)
			},
		)

		authed.GET("/riders/:id/offers",
			auth.RequireRoles(domain.RoleRider, domain.RoleAdmin),
			d.Limiter.Middleware("offer_poll"),
			func(c *gin.Context) {
				actor := auth.CurrentActor(c)
				riderID := c.Param("id")
				if actor.Role == domain.RoleRider && actor.ID != riderID {
					WriteError(c, domain.NewAppError(http.StatusForbidden, "FORBIDDEN", "rider can only view their own offers"))
					return
				}
				offersList, appErr := d.Dispatch.GetRiderOffers(c.Request.Context(), riderID)
				if appErr != nil {
					WriteError(c, appErr)
					return
				}
				c.JSON(http.StatusOK, gin.H{"offers": offersList})
			},
		)

		authed.POST("/riders/:id/offers/:offerId/accept",
			auth.RequireRoles(domain.RoleRider, domain.RoleAdmin),
			func(c *gin.Context) {
				actor := auth.CurrentActor(c)
				riderID := c.Param("id")
				if actor.Role == domain.RoleRider && actor.ID != riderID {
					WriteError(c, domain.NewAppError(http.StatusForbidden, "FORBIDDEN", "rider can only accept their own offers"))
					return
				}
				res, appErr := d.Dispatch.AcceptOffer(c.Request.Context(), riderID, c.Param("offerId"))
				if appErr != nil {
					WriteError(c, appErr)
					return
				}
				c.JSON(http.StatusOK, res)
			},
		)

		// AI Support
		authed.POST("/support/ask",
			d.Limiter.Middleware("support_ask"),
			func(c *gin.Context) {
				actor := auth.CurrentActor(c)
				var req support.AskRequest
				if appErr := BindJSON(c, &req); appErr != nil {
					WriteError(c, appErr)
					return
				}
				res, appErr := d.Support.Ask(c.Request.Context(), actor, req)
				if appErr != nil {
					WriteError(c, appErr)
					return
				}
				c.JSON(http.StatusOK, res)
			},
		)

		// Ops endpoints (surge & delay analytics)
		authed.GET("/ops/delays",
			auth.RequireRoles(domain.RoleAdmin),
			func(c *gin.Context) {
				items, err := d.Support.ListOpsDelays(c.Request.Context(), 100)
				if err != nil {
					WriteError(c, domain.NewAppError(http.StatusInternalServerError, "INTERNAL_ERROR", "failed to classify ops delays"))
					return
				}
				c.JSON(http.StatusOK, gin.H{"delays": items})
			},
		)

		authed.GET("/ops/surge", func(c *gin.Context) {
			lat, err1 := strconv.ParseFloat(c.Query("lat"), 64)
			lng, err2 := strconv.ParseFloat(c.Query("lng"), 64)
			if err1 != nil || err2 != nil || !domain.ValidCoordinates(lat, lng) {
				WriteError(c, domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "valid lat and lng query parameters are required"))
				return
			}
			c.JSON(http.StatusOK, d.Dispatch.GetSurgeSnapshot(c.Request.Context(), lat, lng))
		})
	}

	return r
}
