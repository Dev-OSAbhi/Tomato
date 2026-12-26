package support_test

import (
	"testing"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/support"
)

func TestClassifyDelayFromEvidence(t *testing.T) {
	now := time.Now().UTC()
	readyTime := now.Add(-45 * time.Second)
	acceptedTime := now.Add(-20 * time.Minute)
	noRiderNote := "no eligible rider available"

	// 1. On-time order
	reason, late := support.ClassifyDelayFromEvidence(support.DelayEvidence{
		Status:             domain.StatusAccepted,
		PaymentStatus:      domain.PaymentPaid,
		ElapsedSeconds:     180,
		PromisedETASeconds: 1800,
		AvgPrepSeconds:     600,
		AcceptedAt:         &now,
		Now:                now,
	})
	if reason != domain.DelayOnTime || late {
		t.Fatalf("expected ON_TIME/false, got %s/%v", reason, late)
	}

	// 2. Offer timeout
	reason, late = support.ClassifyDelayFromEvidence(support.DelayEvidence{
		Status:             domain.StatusReady,
		PaymentStatus:      domain.PaymentPaid,
		RiderAssigned:      false,
		ElapsedSeconds:     900,
		PromisedETASeconds: 1800,
		ReadyAt:            &readyTime,
		ExpiredOffers:      2,
		AvailableSupply:    3,
		Now:                now,
	})
	if reason != domain.DelayOfferTimeout || !late {
		t.Fatalf("expected OFFER_TIMEOUT/true, got %s/%v", reason, late)
	}

	// 3. Rider shortage
	reason, late = support.ClassifyDelayFromEvidence(support.DelayEvidence{
		Status:             domain.StatusReady,
		PaymentStatus:      domain.PaymentPaid,
		RiderAssigned:      false,
		ElapsedSeconds:     900,
		PromisedETASeconds: 1800,
		ReadyAt:            &readyTime,
		AvailableSupply:    0,
		LastDispatchNote:   &noRiderNote,
		Now:                now,
	})
	if reason != domain.DelayRiderShortage || !late {
		t.Fatalf("expected RIDER_SHORTAGE/true, got %s/%v", reason, late)
	}

	// 4. Stale rider signal
	reason, late = support.ClassifyDelayFromEvidence(support.DelayEvidence{
		Status:             domain.StatusPickedUp,
		PaymentStatus:      domain.PaymentPaid,
		RiderAssigned:      true,
		RiderOnline:        false,
		ElapsedSeconds:     900,
		PromisedETASeconds: 1800,
		Now:                now,
	})
	if reason != domain.DelayStaleRiderSignal || !late {
		t.Fatalf("expected STALE_RIDER_SIGNAL/true, got %s/%v", reason, late)
	}

	// 5. Preparation delay
	reason, late = support.ClassifyDelayFromEvidence(support.DelayEvidence{
		Status:             domain.StatusAccepted,
		PaymentStatus:      domain.PaymentPaid,
		ElapsedSeconds:     1300,
		PromisedETASeconds: 1800,
		AvgPrepSeconds:     600,
		AcceptedAt:         &acceptedTime,
		Now:                now,
	})
	if reason != domain.DelayPreparation || !late {
		t.Fatalf("expected PREPARATION_DELAY/true, got %s/%v", reason, late)
	}
}
