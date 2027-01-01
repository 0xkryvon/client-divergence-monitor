package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fork-sentinel/capture"
	"fork-sentinel/collectors"
)

func TestInjectedScenariosMeasureDetectionAndSuppressShortReorg(t *testing.T) {
	tests := []struct {
		name     string
		detected bool
		duration time.Duration
		reason   string
	}{
		{name: "short-reorg", detected: false},
		{name: "sustained-split", detected: true, duration: 12 * time.Second, reason: "block_number"},
		{name: "state-root-split", detected: true, duration: 12 * time.Second, reason: "state_root"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := RunInjectedScenario(test.name, 2*time.Second, 12*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if result.Detected != test.detected {
				t.Fatalf("Detected = %t, want %t", result.Detected, test.detected)
			}
			if result.DetectionTime != test.duration || result.Reason != test.reason {
				t.Fatalf("result = %+v", result)
			}
			if result.FalseAlarm || result.MissedDetection {
				t.Fatalf("unexpected error classification: %+v", result)
			}
		})
	}
}

func TestSubmitRawTransactionsRequiresLocalParentAndSendsSignedBytes(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Method string `json:"method"`
			Params []any  `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode JSON-RPC request: %v", err)
		}
		switch request.Method {
		case "eth_getBlockByNumber":
			_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"number":"0x2","hash":"0xparent","stateRoot":"0xstate","timestamp":"0x1"}}`)
		case "eth_sendRawTransaction":
			requests++
			if len(request.Params) != 1 || request.Params[0] != "0xdeadbeef" {
				t.Errorf("unexpected raw transaction request params: %+v", request.Params)
			}
			_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":"0xtxhash"}`)
		default:
			http.Error(w, "unexpected method", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	submissions, err := SubmitRawTransactions(context.Background(), server.URL, "0xparent", []string{"0xdeadbeef"})
	if err != nil {
		t.Fatalf("SubmitRawTransactions() error = %v", err)
	}
	if requests != 1 || len(submissions) != 1 || submissions[0].TransactionHash != "0xtxhash" {
		t.Fatalf("submissions = %+v, requests = %d", submissions, requests)
	}
	if _, err := SubmitRawTransactions(context.Background(), server.URL, "0xwrong-parent", []string{"0xdeadbeef"}); err == nil ||
		!strings.Contains(err.Error(), "expected captured parent") {
		t.Fatalf("wrong parent replay error = %v", err)
	}
	if requests != 1 {
		t.Fatalf("wrong-parent replay submitted transactions: %d", requests-1)
	}
	if _, err := SubmitRawTransactions(context.Background(), "https://example.com", "0xparent", []string{"0xdeadbeef"}); err == nil ||
		!strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("remote replay target error = %v", err)
	}
}

func TestReplayIncidentReproducesCapturedMismatch(t *testing.T) {
	started := time.Unix(100, 0)
	incident := capture.Incident{
		ID:                 "incident-1",
		Pair:               "pair-a",
		DisagreementWindow: "12s",
		StartedAt:          started,
		DetectedAt:         started.Add(14 * time.Second),
		Left: capture.SideEvidence{
			Client: "client-a",
			Head:   collectors.Head{Number: 7, Hash: "0xaaa", StateRoot: "0x1"},
		},
		Right: capture.SideEvidence{
			Client: "client-b",
			Head:   collectors.Head{Number: 7, Hash: "0xbbb", StateRoot: "0x2"},
		},
	}
	result, err := ReplayIncident(incident)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Detected || result.DetectionTime != 14*time.Second || result.Reason != "block_hash" {
		t.Fatalf("unexpected captured replay result: %+v", result)
	}
}
