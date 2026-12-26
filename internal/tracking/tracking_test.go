package tracking_test

import (
	"testing"
	"time"

	"github.com/Dev-OSAbhi/Tomato/internal/tracking"
)

func TestHubPublishAndSubscribe(t *testing.T) {
	hub := tracking.NewHub()
	ch, cleanup := hub.Subscribe("order-1")
	defer cleanup()

	if hub.ActiveSubscriberCount() != 1 {
		t.Fatalf("expected 1 active subscriber, got %d", hub.ActiveSubscriberCount())
	}

	hub.PublishOrderEvent("order-1", 2, "rider_location", map[string]any{
		"order_id":    "order-1",
		"eta_seconds": 320,
	})

	select {
	case ev := <-ch:
		if ev.Event != "rider_location" || ev.Version != 2 {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for SSE event")
	}

	cleanup()
	if hub.ActiveSubscriberCount() != 0 {
		t.Fatalf("expected 0 subscribers after cleanup, got %d", hub.ActiveSubscriberCount())
	}
}
