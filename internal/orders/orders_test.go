package orders_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/Dev-OSAbhi/Tomato/internal/orders"
)

func signWebhook(secret string, ts int64, raw []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(fmt.Sprintf("%d.%s", ts, raw)))
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func TestVerifyWebhookSignature(t *testing.T) {
	secret := "whsec_aiopen_r2_test"
	body := []byte(`{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"00000000-0000-0000-0000-000000000001","amount":15000}}`)
	now := time.Unix(1700000000, 0)

	// Valid signature
	sig := signWebhook(secret, now.Unix(), body)
	if err := orders.VerifyWebhookSignature(secret, sig, body, now, 5*time.Minute); err != nil {
		t.Fatalf("expected valid signature, got %v", err)
	}

	// Tampered body
	tampered := []byte(`{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"00000000-0000-0000-0000-000000000001","amount":1}}`)
	if err := orders.VerifyWebhookSignature(secret, sig, tampered, now, 5*time.Minute); err == nil {
		t.Fatal("expected tampered body to fail verification")
	}

	// Wrong secret
	badSig := signWebhook("wrong_secret", now.Unix(), body)
	if err := orders.VerifyWebhookSignature(secret, badSig, body, now, 5*time.Minute); err == nil {
		t.Fatal("expected wrong secret to fail verification")
	}

	// Expired timestamp (> 5 min)
	oldSig := signWebhook(secret, now.Add(-6*time.Minute).Unix(), body)
	if err := orders.VerifyWebhookSignature(secret, oldSig, body, now, 5*time.Minute); err == nil {
		t.Fatal("expected expired timestamp to fail verification")
	}
}

func TestComputeOrderETA(t *testing.T) {
	// ~1.5 km distance at ~6.1 m/s
	etaBeforePickup := orders.ComputeOrderETA(domain.StatusReady, 12.9716, 77.5946, 12.9816, 77.5946, 12.9680, 77.5946, 6.1)
	etaAfterPickup := orders.ComputeOrderETA(domain.StatusPickedUp, 12.9716, 77.5946, 12.9816, 77.5946, 12.9720, 77.5946, 6.1)
	if etaBeforePickup <= etaAfterPickup {
		t.Fatalf("expected before-pickup ETA (%d) > after-pickup ETA (%d)", etaBeforePickup, etaAfterPickup)
	}
	if etaAfterPickup < 60 {
		t.Fatalf("expected realistic ETA >= 60s, got %d", etaAfterPickup)
	}
}
