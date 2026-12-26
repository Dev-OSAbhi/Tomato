package auth

import (
	"context"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	CtxActorIDKey   = "actor_id"
	CtxActorRoleKey = "actor_role"
	CtxActorNameKey = "actor_name"
)

// Claims represents the Tomato JWT payload.
type Claims struct {
	Role domain.Role `json:"role"`
	Name string      `json:"name"`
	jwt.RegisteredClaims
}

// Actor represents an authenticated caller extracted from JWT.
type Actor struct {
	ID   string
	Role domain.Role
	Name string
}

// IssueToken signs a HS256 JWT for the given actor.
func IssueToken(secret, userID string, role domain.Role, name string, ttl time.Duration) (string, error) {
	now := time.Now().UTC()
	claims := Claims{
		Role: role,
		Name: name,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return tok.SignedString([]byte(secret))
}

// VerifyToken parses and validates an HS256 JWT string.
func VerifyToken(secret, tokenStr string) (*Actor, error) {
	if strings.TrimSpace(tokenStr) == "" {
		return nil, errors.New("empty token")
	}
	token, err := jwt.ParseWithClaims(tokenStr, &Claims{}, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return []byte(secret), nil
	}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired())
	if err != nil {
		return nil, err
	}
	claims, ok := token.Claims.(*Claims)
	if !ok || !token.Valid {
		return nil, errors.New("invalid token claims")
	}
	if claims.Subject == "" || !domain.ValidRole(string(claims.Role)) {
		return nil, errors.New("invalid subject or role")
	}
	return &Actor{
		ID:   claims.Subject,
		Role: claims.Role,
		Name: claims.Name,
	}, nil
}

// Middleware validates JWT from Authorization Bearer header or ?token= query param (for SSE).
func Middleware(secret string) gin.HandlerFunc {
	return func(c *gin.Context) {
		var raw string
		authHeader := c.GetHeader("Authorization")
		if authHeader != "" {
			parts := strings.SplitN(authHeader, " ", 2)
			if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
				abortError(c, domain.NewAppError(401, "UNAUTHORIZED", "Authorization header must use Bearer scheme"))
				return
			}
			raw = strings.TrimSpace(parts[1])
		} else if q := c.Query("token"); q != "" {
			raw = strings.TrimSpace(q)
		}

		if raw == "" {
			abortError(c, domain.NewAppError(401, "UNAUTHORIZED", "Missing authentication token"))
			return
		}

		actor, err := VerifyToken(secret, raw)
		if err != nil {
			abortError(c, domain.NewAppError(401, "UNAUTHORIZED", "Invalid or expired authentication token"))
			return
		}

		c.Set(CtxActorIDKey, actor.ID)
		c.Set(CtxActorRoleKey, actor.Role)
		c.Set(CtxActorNameKey, actor.Name)
		c.Next()
	}
}

// RequireRoles restricts access to the specified roles.
func RequireRoles(roles ...domain.Role) gin.HandlerFunc {
	allowed := make(map[domain.Role]struct{}, len(roles))
	for _, r := range roles {
		allowed[r] = struct{}{}
	}
	return func(c *gin.Context) {
		actor := CurrentActor(c)
		if actor == nil {
			abortError(c, domain.NewAppError(401, "UNAUTHORIZED", "Missing authentication context"))
			return
		}
		if _, ok := allowed[actor.Role]; !ok {
			abortError(c, domain.NewAppError(403, "FORBIDDEN", fmt.Sprintf("Role %q is not authorized for this endpoint", actor.Role)))
			return
		}
		c.Next()
	}
}

// CurrentActor returns the authenticated actor stored in gin.Context.
func CurrentActor(c *gin.Context) *Actor {
	idVal, okID := c.Get(CtxActorIDKey)
	roleVal, okRole := c.Get(CtxActorRoleKey)
	if !okID || !okRole {
		return nil
	}
	nameVal, _ := c.Get(CtxActorNameKey)
	name, _ := nameVal.(string)
	return &Actor{
		ID:   idVal.(string),
		Role: roleVal.(domain.Role),
		Name: name,
	}
}

func abortError(c *gin.Context, err *domain.AppError) {
	c.AbortWithStatusJSON(err.HTTPStatus, domain.ErrorResponse{
		Error: domain.APIError{
			Code:    err.Code,
			Message: err.Message,
			Details: err.Details,
		},
	})
}

// Service handles actor registration, login, and eval actor seeding.
type Service struct {
	pool      *pgxpool.Pool
	jwtSecret string
}

// NewService creates an auth Service.
func NewService(pool *pgxpool.Pool, jwtSecret string) *Service {
	return &Service{pool: pool, jwtSecret: jwtSecret}
}

// RegisterInput defines payload for user registration.
type RegisterInput struct {
	Name           string  `json:"name"`
	Email          string  `json:"email"`
	Password       string  `json:"password"`
	Role           string  `json:"role"`
	Lat            float64 `json:"lat"`
	Lng            float64 `json:"lng"`
	RiderCapacity  int     `json:"capacity"`
	AvgPrepSeconds int     `json:"avg_prep_seconds"`
}

// AuthResult contains user metadata and JWT token.
type AuthResult struct {
	ID       string      `json:"id"`
	Role     domain.Role `json:"role"`
	Name     string      `json:"name"`
	Email    string      `json:"email,omitempty"`
	Token    string      `json:"token"`
	Capacity *int        `json:"capacity,omitempty"`
}

// Register creates a user (and restaurant/rider profile if applicable) and issues a JWT.
func (s *Service) Register(ctx context.Context, in RegisterInput) (*AuthResult, *domain.AppError) {
	if strings.TrimSpace(in.Name) == "" {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "name is required")
	}
	if strings.TrimSpace(in.Email) == "" || !strings.Contains(in.Email, "@") {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "valid email is required")
	}
	if len(in.Password) < 6 {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "password must be at least 6 characters")
	}
	if in.Role == string(domain.RoleAdmin) {
		return nil, domain.NewAppError(403, "FORBIDDEN", "admin accounts require operator provisioning")
	}
	if !domain.ValidRole(in.Role) {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "role must be one of customer, restaurant, rider")
	}
	if in.Role == string(domain.RoleRestaurant) && !domain.ValidCoordinates(in.Lat, in.Lng) {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "valid restaurant lat and lng are required")
	}
	capacity := in.RiderCapacity
	if capacity == 0 {
		capacity = 2
	}
	if in.Role == string(domain.RoleRider) && capacity < 1 {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "rider capacity must be >= 1")
	}

	hash, err := hashPassword(in.Password)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to prepare account")
	}
	id := uuid.NewString()
	email := strings.ToLower(strings.TrimSpace(in.Email))

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to start transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = tx.Exec(ctx,
		`INSERT INTO users (id, role, name, email, password_hash) VALUES ($1, $2, $3, $4, $5)`,
		id, in.Role, strings.TrimSpace(in.Name), email, hash,
	)
	if err != nil {
		if strings.Contains(err.Error(), "23505") {
			return nil, domain.NewAppError(409, "CONFLICT", "email is already registered")
		}
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to create user")
	}

	var capPtr *int
	switch domain.Role(in.Role) {
	case domain.RoleRestaurant:
		prep := in.AvgPrepSeconds
		if prep <= 0 {
			prep = 600
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO restaurants (id, name, lat, lng, avg_prep_seconds) VALUES ($1, $2, $3, $4, $5)`,
			id, strings.TrimSpace(in.Name), in.Lat, in.Lng, prep,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to create restaurant profile")
		}
	case domain.RoleRider:
		if _, err := tx.Exec(ctx,
			`INSERT INTO riders (id, name, capacity) VALUES ($1, $2, $3)`,
			id, strings.TrimSpace(in.Name), capacity,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to create rider profile")
		}
		capCopy := capacity
		capPtr = &capCopy
		if domain.ValidCoordinates(in.Lat, in.Lng) && (in.Lat != 0 || in.Lng != 0) {
			if _, err := tx.Exec(ctx,
				`INSERT INTO rider_locations (rider_id, lat, lng, last_seen_at, is_online) VALUES ($1, $2, $3, NOW(), TRUE)`,
				id, in.Lat, in.Lng,
			); err != nil {
				return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to initialize rider location")
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit registration")
	}

	tok, err := IssueToken(s.jwtSecret, id, domain.Role(in.Role), strings.TrimSpace(in.Name), 24*time.Hour)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to sign JWT")
	}

	return &AuthResult{
		ID:       id,
		Role:     domain.Role(in.Role),
		Name:     strings.TrimSpace(in.Name),
		Email:    email,
		Token:    tok,
		Capacity: capPtr,
	}, nil
}

// Login authenticates an existing user and issues a JWT.
func (s *Service) Login(ctx context.Context, email, password string) (*AuthResult, *domain.AppError) {
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" || password == "" {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "email and password are required")
	}

	var id, role, name, storedHash string
	err := s.pool.QueryRow(ctx,
		`SELECT id::text, role, name, COALESCE(password_hash, '') FROM users WHERE email = $1`,
		email,
	).Scan(&id, &role, &name, &storedHash)
	if err != nil || !verifyPassword(password, storedHash) {
		return nil, domain.NewAppError(401, "UNAUTHORIZED", "invalid email or password")
	}

	if !strings.HasPrefix(storedHash, passwordFormat) {
		upgraded, err := hashPassword(password)
		if err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to upgrade account")
		}
		if _, err := s.pool.Exec(ctx, `UPDATE users SET password_hash = $2 WHERE id = $1 AND password_hash = $3`, id, upgraded, storedHash); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to upgrade account")
		}
	}
	tok, err := IssueToken(s.jwtSecret, id, domain.Role(role), name, 24*time.Hour)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to sign JWT")
	}

	return &AuthResult{
		ID:    id,
		Role:  domain.Role(role),
		Name:  name,
		Email: email,
		Token: tok,
	}, nil
}

// EvalActorsRequest matches the exact test hook contract for POST /api/eval/actors.
type EvalActorsRequest struct {
	Riders        int              `json:"riders"`
	Restaurants   int              `json:"restaurants"`
	Customers     int              `json:"customers"`
	Near          *domain.GeoPoint `json:"near"`
	RiderCapacity int              `json:"rider_capacity"`
}

// EvalRider represents a seeded rider in the eval response.
type EvalRider struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

// EvalActor represents a seeded restaurant or customer in the eval response.
type EvalActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// EvalActorsResponse matches the exact test hook output contract.
type EvalActorsResponse struct {
	Riders      []EvalRider `json:"riders"`
	Restaurants []EvalActor `json:"restaurants"`
	Customers   []EvalActor `json:"customers"`
}

// SeedEvalActors creates test actors near the given coordinates and returns signed JWTs.
func (s *Service) SeedEvalActors(ctx context.Context, req EvalActorsRequest) (*EvalActorsResponse, *domain.AppError) {
	if req.Riders < 0 || req.Restaurants < 0 || req.Customers < 0 {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "actor counts must be non-negative")
	}
	if req.Riders > 1000 || req.Restaurants > 500 || req.Customers > 2000 {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "actor counts exceed per-call seed limits")
	}
	if req.Near == nil || !domain.ValidCoordinates(req.Near.Lat, req.Near.Lng) {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "near.lat and near.lng must be valid coordinates")
	}
	capacity := req.RiderCapacity
	if capacity == 0 {
		capacity = 2
	}
	if capacity < 1 {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "rider_capacity must be >= 1")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to start eval transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	resp := &EvalActorsResponse{
		Riders:      make([]EvalRider, 0, req.Riders),
		Restaurants: make([]EvalActor, 0, req.Restaurants),
		Customers:   make([]EvalActor, 0, req.Customers),
	}

	for i := 0; i < req.Restaurants; i++ {
		id := uuid.NewString()
		name := fmt.Sprintf("Eval Restaurant %d", i+1)
		// Place within ~150m of `near`
		lat, lng := jitterCoord(req.Near.Lat, req.Near.Lng, i, 0.0005)
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id, role, name) VALUES ($1, 'restaurant', $2)`,
			id, name,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to insert restaurant user")
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO restaurants (id, name, lat, lng, avg_prep_seconds) VALUES ($1, $2, $3, $4, 300)`,
			id, name, lat, lng,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to insert restaurant")
		}
		tok, err := IssueToken(s.jwtSecret, id, domain.RoleRestaurant, name, 24*time.Hour)
		if err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to issue restaurant token")
		}
		resp.Restaurants = append(resp.Restaurants, EvalActor{ID: id, Token: tok})
	}

	for i := 0; i < req.Riders; i++ {
		id := uuid.NewString()
		name := fmt.Sprintf("Eval Rider %d", i+1)
		lat, lng := jitterCoord(req.Near.Lat, req.Near.Lng, i+100, 0.0008)
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id, role, name) VALUES ($1, 'rider', $2)`,
			id, name,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to insert rider user")
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO riders (id, name, capacity) VALUES ($1, $2, $3)`,
			id, name, capacity,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to insert rider")
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO rider_locations (rider_id, lat, lng, last_seen_at, is_online) VALUES ($1, $2, $3, NOW(), TRUE)`,
			id, lat, lng,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to seed rider location")
		}
		tok, err := IssueToken(s.jwtSecret, id, domain.RoleRider, name, 24*time.Hour)
		if err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to issue rider token")
		}
		resp.Riders = append(resp.Riders, EvalRider{ID: id, Token: tok, Capacity: capacity})
	}

	for i := 0; i < req.Customers; i++ {
		id := uuid.NewString()
		name := fmt.Sprintf("Eval Customer %d", i+1)
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id, role, name) VALUES ($1, 'customer', $2)`,
			id, name,
		); err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to insert customer user")
		}
		tok, err := IssueToken(s.jwtSecret, id, domain.RoleCustomer, name, 24*time.Hour)
		if err != nil {
			return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to issue customer token")
		}
		resp.Customers = append(resp.Customers, EvalActor{ID: id, Token: tok})
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, domain.NewAppError(500, "INTERNAL_ERROR", "failed to commit eval actors")
	}
	return resp, nil
}

func jitterCoord(lat, lng float64, idx int, scale float64) (float64, float64) {
	if idx == 0 {
		return lat, lng
	}
	angle := float64(idx) * 2.399963229728653 // golden angle
	r := scale * math.Sqrt(float64(idx%10+1)) / 3.5
	return clampLat(lat + r*math.Sin(angle)), clampLng(lng + r*math.Cos(angle))
}

func clampLat(lat float64) float64 {
	if lat > 90 {
		return 90
	}
	if lat < -90 {
		return -90
	}
	return lat
}

func clampLng(lng float64) float64 {
	if lng > 180 {
		return lng - 360
	}
	if lng < -180 {
		return lng + 360
	}
	return lng
}

const passwordFormat = "pbkdf2-sha256-600000:"

func hashPassword(password string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	key, err := pbkdf2.Key(sha256.New, password, salt, 600000, 32)
	if err != nil {
		return "", err
	}
	return passwordFormat + hex.EncodeToString(salt) + ":" + hex.EncodeToString(key), nil
}

func verifyPassword(password, stored string) bool {
	encoded, modern := strings.CutPrefix(stored, passwordFormat)
	parts := strings.SplitN(encoded, ":", 2)
	if len(parts) != 2 {
		return false
	}
	salt, err := hex.DecodeString(parts[0])
	if err != nil {
		return false
	}
	expected, err := hex.DecodeString(parts[1])
	if err != nil {
		return false
	}
	if modern {
		key, err := pbkdf2.Key(sha256.New, password, salt, 600000, 32)
		return err == nil && subtle.ConstantTimeCompare(key, expected) == 1
	}
	sum := sha256.Sum256(append(salt, []byte(password)...))
	return subtle.ConstantTimeCompare(sum[:], expected) == 1
}
