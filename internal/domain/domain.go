package domain

import (
	"fmt"
	"math"
	"time"
)

// Role represents an authenticated actor's role.
type Role string

const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

// ValidRole returns true if role is one of the four supported roles.
func ValidRole(r string) bool {
	switch Role(r) {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	default:
		return false
	}
}

// OrderStatus represents the order lifecycle state.
type OrderStatus string

const (
	StatusPlaced    OrderStatus = "PLACED"
	StatusAccepted  OrderStatus = "ACCEPTED"
	StatusReady     OrderStatus = "READY"
	StatusPickedUp  OrderStatus = "PICKED_UP"
	StatusDelivered OrderStatus = "DELIVERED"
	StatusCancelled OrderStatus = "CANCELLED"
)

// ValidStatus checks if status is a known OrderStatus.
func ValidStatus(s string) bool {
	switch OrderStatus(s) {
	case StatusPlaced, StatusAccepted, StatusReady, StatusPickedUp, StatusDelivered, StatusCancelled:
		return true
	default:
		return false
	}
}

// PaymentStatus tracks payment and refund lifecycle.
type PaymentStatus string

const (
	PaymentPending       PaymentStatus = "PENDING"
	PaymentPaid          PaymentStatus = "PAID"
	PaymentRefundPending PaymentStatus = "REFUND_PENDING"
	PaymentRefunded      PaymentStatus = "REFUNDED"
)

// ClaimStatus represents a rider offer/assignment slot claim state.
type ClaimStatus string

const (
	ClaimOffered   ClaimStatus = "OFFERED"
	ClaimAccepted  ClaimStatus = "ACCEPTED"
	ClaimExpired   ClaimStatus = "EXPIRED"
	ClaimRejected  ClaimStatus = "REJECTED"
	ClaimCancelled ClaimStatus = "CANCELLED"
	ClaimCompleted ClaimStatus = "COMPLETED"
)

// DelayReason classifies why an order is delayed for ops and support.
type DelayReason string

const (
	DelayOnTime           DelayReason = "ON_TIME"
	DelayPaymentPending   DelayReason = "PAYMENT_PENDING"
	DelayPreparation      DelayReason = "PREPARATION_DELAY"
	DelayRiderShortage    DelayReason = "RIDER_SHORTAGE"
	DelayOfferTimeout     DelayReason = "OFFER_TIMEOUT"
	DelayStaleRiderSignal DelayReason = "STALE_RIDER_SIGNAL"
	DelayTransit          DelayReason = "TRANSIT_DELAY"
	DelayUnknown          DelayReason = "UNKNOWN"
)

// APIError is the single consistent error format returned across all endpoints.
type APIError struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

// ErrorResponse wraps APIError under the "error" JSON key.
type ErrorResponse struct {
	Error APIError `json:"error"`
}

// AppError is an error carrying an HTTP status code and structured APIError.
type AppError struct {
	HTTPStatus int
	Code       string
	Message    string
	Details    map[string]any
}

func (e *AppError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// NewAppError creates a structured AppError.
func NewAppError(status int, code, message string, details ...map[string]any) *AppError {
	var d map[string]any
	if len(details) > 0 {
		d = details[0]
	}
	return &AppError{
		HTTPStatus: status,
		Code:       code,
		Message:    message,
		Details:    d,
	}
}

// OrderItem describes an item inside an order.
type OrderItem struct {
	ItemID    string `json:"item_id,omitempty"`
	Name      string `json:"name"`
	Quantity  int    `json:"quantity"`
	UnitPrice int64  `json:"unit_price"`
}

// GeoPoint represents a latitude/longitude coordinate pair.
type GeoPoint struct {
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
	Address string  `json:"address,omitempty"`
}

// RiderLocationSnapshot represents the latest observed rider location.
type RiderLocationSnapshot struct {
	Lat      float64   `json:"lat"`
	Lng      float64   `json:"lng"`
	SpeedMps float64   `json:"speed_mps,omitempty"`
	Heading  float64   `json:"heading,omitempty"`
	AsOf     time.Time `json:"as_of"`
}

// Order is the canonical order representation returned by the API.
type Order struct {
	ID                 string                 `json:"id"`
	CustomerID         string                 `json:"customer_id"`
	RestaurantID       string                 `json:"restaurant_id"`
	RiderID            *string                `json:"rider_id,omitempty"`
	Status             OrderStatus            `json:"status"`
	PaymentStatus      PaymentStatus          `json:"payment_status"`
	Total              int64                  `json:"total"`
	Items              []OrderItem            `json:"items"`
	Dropoff            GeoPoint               `json:"dropoff"`
	RestaurantLocation *GeoPoint              `json:"restaurant_location,omitempty"`
	Version            int64                  `json:"version"`
	PromisedETASeconds int                    `json:"promised_eta_seconds"`
	ETASeconds         *int                   `json:"eta_seconds"`
	ETAQuality         string                 `json:"eta_quality"`
	SurgeMultiplier    float64                `json:"surge_multiplier"`
	RiderOnline        *bool                  `json:"rider_online,omitempty"`
	RiderLocation      *RiderLocationSnapshot `json:"rider_location,omitempty"`
	AsOf               time.Time              `json:"as_of"`
	CancelReason       *string                `json:"cancel_reason,omitempty"`
	PlacedAt           time.Time              `json:"placed_at"`
	PaidAt             *time.Time             `json:"paid_at,omitempty"`
	AcceptedAt         *time.Time             `json:"accepted_at,omitempty"`
	ReadyAt            *time.Time             `json:"ready_at,omitempty"`
	PickedUpAt         *time.Time             `json:"picked_up_at,omitempty"`
	DeliveredAt        *time.Time             `json:"delivered_at,omitempty"`
	CancelledAt        *time.Time             `json:"cancelled_at,omitempty"`
	UpdatedAt          time.Time              `json:"updated_at"`
}

// TransitionPolicy defines who can execute a state transition and whether payment is required.
var allowedForwardTransitions = map[OrderStatus]OrderStatus{
	StatusPlaced:   StatusAccepted,
	StatusAccepted: StatusReady,
	StatusReady:    StatusPickedUp,
	StatusPickedUp: StatusDelivered,
}

// ValidateTransition enforces the order state machine, role permissions, and payment gate.
func ValidateTransition(
	from OrderStatus,
	to OrderStatus,
	paymentStatus PaymentStatus,
	role Role,
	actorID string,
	customerID string,
	restaurantID string,
	riderID *string,
) *AppError {
	if !ValidStatus(string(to)) {
		return NewAppError(400, "VALIDATION_ERROR", fmt.Sprintf("Unknown target status %q", to))
	}
	if from == to {
		return NewAppError(409, "INVALID_STATE_TRANSITION", fmt.Sprintf("Order is already in status %s", from))
	}

	if to == StatusCancelled {
		switch from {
		case StatusPlaced:
			if role == RoleAdmin ||
				(role == RoleCustomer && actorID == customerID) ||
				(role == RoleRestaurant && actorID == restaurantID) {
				return nil
			}
			return NewAppError(403, "FORBIDDEN", "Actor is not permitted to cancel this order")
		case StatusAccepted, StatusReady:
			if role == RoleCustomer {
				return NewAppError(409, "CANCELLATION_NOT_ALLOWED", "Customers can only cancel orders while PLACED")
			}
			if role == RoleAdmin || (role == RoleRestaurant && actorID == restaurantID) {
				return nil
			}
			return NewAppError(403, "FORBIDDEN", "Only the restaurant or admin can cancel after acceptance")
		default:
			return NewAppError(409, "INVALID_STATE_TRANSITION", fmt.Sprintf("Cannot cancel order in status %s", from))
		}
	}

	expectedNext, ok := allowedForwardTransitions[from]
	if !ok || expectedNext != to {
		return NewAppError(409, "INVALID_STATE_TRANSITION", fmt.Sprintf("Illegal transition from %s to %s", from, to))
	}

	switch to {
	case StatusAccepted:
		if role != RoleAdmin && !(role == RoleRestaurant && actorID == restaurantID) {
			return NewAppError(403, "FORBIDDEN", "Only the restaurant or admin can accept an order")
		}
		if paymentStatus != PaymentPaid {
			return NewAppError(409, "PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds")
		}
	case StatusReady:
		if role != RoleAdmin && !(role == RoleRestaurant && actorID == restaurantID) {
			return NewAppError(403, "FORBIDDEN", "Only the restaurant or admin can mark an order READY")
		}
	case StatusPickedUp:
		if role != RoleAdmin && !(role == RoleRider && riderID != nil && actorID == *riderID) {
			return NewAppError(403, "FORBIDDEN", "Only the assigned rider or admin can mark PICKED_UP")
		}
	case StatusDelivered:
		if role != RoleAdmin && !(role == RoleRider && riderID != nil && actorID == *riderID) {
			return NewAppError(403, "FORBIDDEN", "Only the assigned rider or admin can mark DELIVERED")
		}
	}

	return nil
}

// HaversineKm calculates great-circle distance in kilometers between two coordinates.
func HaversineKm(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusKm = 6371.0
	dLat := (lat2 - lat1) * math.Pi / 180.0
	dLng := (lng2 - lng1) * math.Pi / 180.0
	rLat1 := lat1 * math.Pi / 180.0
	rLat2 := lat2 * math.Pi / 180.0

	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(rLat1)*math.Cos(rLat2)*math.Sin(dLng/2)*math.Sin(dLng/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthRadiusKm * c
}

// ValidCoordinates verifies latitude and longitude bounds.
func ValidCoordinates(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsNaN(lng) || math.IsInf(lat, 0) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -90.0 && lat <= 90.0 && lng >= -180.0 && lng <= 180.0
}
