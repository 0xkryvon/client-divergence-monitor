package collectors

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestBeaconSnapshot(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/eth/v1/beacon/headers/head":
			_, _ = fmt.Fprint(w, `{"data":{"root":"0xabc","header":{"message":{"slot":"320","state_root":"0xdef"}}}}`)
		case "/eth/v1/beacon/states/head/finality_checkpoints":
			_, _ = fmt.Fprint(w, `{"data":{"finalized":{"epoch":"8"},"current_justified":{"epoch":"9"}}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	snapshot, err := NewBeaconClient(server.URL, time.Second).Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if snapshot.Slot != 320 || snapshot.Root != "0xabc" || snapshot.StateRoot != "0xdef" {
		t.Fatalf("unexpected Beacon head: %+v", snapshot)
	}
	if snapshot.FinalizedEpoch != 8 || snapshot.CurrentJustifiedEpoch != 9 {
		t.Fatalf("unexpected finality checkpoints: %+v", snapshot)
	}
	if snapshot.FinalityLagEpochs() != 2 {
		t.Fatalf("FinalityLagEpochs() = %d, want 2", snapshot.FinalityLagEpochs())
	}
}
