package collectors

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLatestHead(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Method string `json:"method"`
			Params []any  `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
		}
		if request.Method != "eth_getBlockByNumber" || len(request.Params) != 2 || request.Params[0] != "latest" {
			t.Errorf("unexpected request: %+v", request)
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"number":"0x2a","hash":"0xabc","stateRoot":"0xdef","timestamp":"0x6553f100"}}`))
	}))
	defer server.Close()

	head, err := NewRPCClient(server.URL, time.Second).LatestHead(context.Background())
	if err != nil {
		t.Fatalf("LatestHead() error = %v", err)
	}
	if head.Number != 42 || head.Hash != "0xabc" || head.StateRoot != "0xdef" {
		t.Fatalf("unexpected head: %+v", head)
	}
	if head.Timestamp.IsZero() {
		t.Fatal("expected parsed block timestamp")
	}
}

func TestLatestHeadReturnsRPCError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"unavailable"}}`))
	}))
	defer server.Close()

	_, err := NewRPCClient(server.URL, time.Second).LatestHead(context.Background())
	if err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("LatestHead() error = %v, want JSON-RPC error", err)
	}
}

func TestRegistryRetainsLastHeadOnFailedPoll(t *testing.T) {
	client := ClientConfig{Pair: "pair-a", Name: "node-1"}
	registry := NewRegistry([]ClientConfig{client})
	firstSeen := time.Unix(100, 0)
	registry.Record(client, Head{Number: 7, Hash: "0xabc"}, nil, firstSeen)
	registry.Record(client, Head{}, context.DeadlineExceeded, time.Unix(110, 0))

	got := registry.Snapshot()[0]
	if got.Up {
		t.Fatal("expected most recent poll to be marked down")
	}
	if got.Head.Number != 7 || !got.LastSuccess.Equal(firstSeen) {
		t.Fatalf("failed poll erased last successful observation: %+v", got)
	}
}
