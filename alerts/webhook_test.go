package alerts

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fork-sentinel/capture"
)

func TestWebhookSendsIncidentEventAndSurfacesRejection(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		var event Event
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Errorf("decode alert: %v", err)
		}
		if event.Type != "diverged" || event.Incident.ID != "incident-1" {
			t.Errorf("unexpected alert payload: %+v", event)
		}
		if requests == 1 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Error(w, "rejected", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	webhook := NewWebhook(server.URL, time.Second)
	event := Event{Type: "diverged", Incident: capture.Incident{ID: "incident-1", Pair: "pair-a"}}
	if err := webhook.Notify(context.Background(), event); err != nil {
		t.Fatalf("Notify() error = %v", err)
	}
	if err := webhook.Notify(context.Background(), event); err == nil {
		t.Fatal("Notify() should return webhook rejection")
	}
}
