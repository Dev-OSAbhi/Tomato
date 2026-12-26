package domain_test

import (
	"testing"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
)

func TestValidateTransition_LegalAndIllegal(t *testing.T) {
	riderID := "rider-1"

	// PLACED -> ACCEPTED requires PAID + restaurant/admin
	if err := domain.ValidateTransition(domain.StatusPlaced, domain.StatusAccepted, domain.PaymentPending, domain.RoleRestaurant, "rest-1", "cust-1", "rest-1", nil); err == nil {
		t.Fatal("expected error accepting unpaid order")
	}
	if err := domain.ValidateTransition(domain.StatusPlaced, domain.StatusAccepted, domain.PaymentPaid, domain.RoleRestaurant, "rest-1", "cust-1", "rest-1", nil); err != nil {
		t.Fatalf("unexpected error accepting paid order: %v", err)
	}
	if err := domain.ValidateTransition(domain.StatusPlaced, domain.StatusAccepted, domain.PaymentPaid, domain.RoleCustomer, "cust-1", "cust-1", "rest-1", nil); err == nil {
		t.Fatal("expected error when customer tries to accept")
	}

	// Skip state illegal
	if err := domain.ValidateTransition(domain.StatusPlaced, domain.StatusReady, domain.PaymentPaid, domain.RoleRestaurant, "rest-1", "cust-1", "rest-1", nil); err == nil {
		t.Fatal("expected error skipping ACCEPTED")
	}

	// READY -> PICKED_UP requires assigned rider
	if err := domain.ValidateTransition(domain.StatusReady, domain.StatusPickedUp, domain.PaymentPaid, domain.RoleRider, "rider-2", "cust-1", "rest-1", &riderID); err == nil {
		t.Fatal("expected error when unassigned rider tries pickup")
	}
	if err := domain.ValidateTransition(domain.StatusReady, domain.StatusPickedUp, domain.PaymentPaid, domain.RoleRider, "rider-1", "cust-1", "rest-1", &riderID); err != nil {
		t.Fatalf("unexpected error on assigned rider pickup: %v", err)
	}

	// Cancellation rules
	if err := domain.ValidateTransition(domain.StatusPlaced, domain.StatusCancelled, domain.PaymentPending, domain.RoleCustomer, "cust-1", "cust-1", "rest-1", nil); err != nil {
		t.Fatalf("customer should be able to cancel PLACED order: %v", err)
	}
	if err := domain.ValidateTransition(domain.StatusAccepted, domain.StatusCancelled, domain.PaymentPaid, domain.RoleCustomer, "cust-1", "cust-1", "rest-1", nil); err == nil {
		t.Fatal("customer must not cancel ACCEPTED order")
	}
	if err := domain.ValidateTransition(domain.StatusReady, domain.StatusCancelled, domain.PaymentPaid, domain.RoleRestaurant, "rest-1", "cust-1", "rest-1", nil); err != nil {
		t.Fatalf("restaurant should be able to cancel READY order: %v", err)
	}
	if err := domain.ValidateTransition(domain.StatusPickedUp, domain.StatusCancelled, domain.PaymentPaid, domain.RoleAdmin, "admin-1", "cust-1", "rest-1", &riderID); err == nil {
		t.Fatal("nobody should cancel PICKED_UP order")
	}
}
