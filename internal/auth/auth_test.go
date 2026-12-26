package auth_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/auth"
	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/gin-gonic/gin"
)

func TestJWTRoundTripAndMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	secret := "test-secret-123"

	tok, err := auth.IssueToken(secret, "user-1", domain.RoleCustomer, "Alice", time.Hour)
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	actor, err := auth.VerifyToken(secret, tok)
	if err != nil {
		t.Fatalf("verify token: %v", err)
	}
	if actor.ID != "user-1" || actor.Role != domain.RoleCustomer || actor.Name != "Alice" {
		t.Fatalf("unexpected actor: %+v", actor)
	}

	if _, err := auth.VerifyToken("wrong-secret", tok); err == nil {
		t.Fatal("expected error with wrong secret")
	}

	r := gin.New()
	r.GET("/customer-only", auth.Middleware(secret), auth.RequireRoles(domain.RoleCustomer), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	// Missing token -> 401
	req := httptest.NewRequest(http.MethodGet, "/customer-only", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", w.Code)
	}

	// Rider token on customer-only -> 403
	riderTok, _ := auth.IssueToken(secret, "rider-1", domain.RoleRider, "Bob", time.Hour)
	req = httptest.NewRequest(http.MethodGet, "/customer-only", nil)
	req.Header.Set("Authorization", "Bearer "+riderTok)
	w = httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", w.Code)
	}

	// Customer token via ?token= query param (SSE pattern) -> 200
	req = httptest.NewRequest(http.MethodGet, "/customer-only?token="+tok, nil)
	w = httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}
