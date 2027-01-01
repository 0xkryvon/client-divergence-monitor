package capture

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fork-sentinel/collectors"
	"fork-sentinel/detectors"
	"fork-sentinel/storage"
)

func TestManagerCapturesEvidenceAndPersistsResolution(t *testing.T) {
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Method string `json:"method"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode RPC request: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		var result any = map[string]string{"method": request.Method}
		if request.Method == "eth_getBlockByHash" {
			result = map[string]any{"transactions": []map[string]string{{"hash": "0xtx"}}}
		}
		if request.Method == "eth_getRawTransactionByHash" {
			result = "0xdeadbeef"
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result}); err != nil {
			t.Errorf("encode RPC response: %v", err)
		}
	}))
	defer rpc.Close()

	store, err := storage.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(t.TempDir(), store, 12*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ArtifactPath("../outside", "left", "block"); err == nil {
		t.Fatal("ArtifactPath() accepted a traversal path")
	}

	started := time.Unix(100, 0).UTC()
	detected := started.Add(12 * time.Second)
	left, right := pairObservations(rpc.URL)
	transition := detectors.Transition{
		State: "diverged",
		Status: detectors.PairStatus{
			Pair:             "pair-a",
			Reason:           "block_hash",
			Since:            started,
			MismatchDuration: 12 * time.Second,
			Left:             left,
			Right:            right,
		},
	}
	incident, captureDone, err := manager.Handle(transition, detected)
	if err != nil {
		t.Fatalf("Handle(diverged) error = %v", err)
	}
	if captureDone == nil {
		t.Fatal("Handle(diverged) returned no capture completion signal")
	}
	if active := manager.ActiveIncidents(); len(active) != 1 || active[0].ID != incident.ID {
		t.Fatalf("active incident index = %+v", active)
	}
	select {
	case <-captureDone:
	case <-time.After(5 * time.Second):
		t.Fatal("evidence capture did not complete")
	}
	manager.Wait()

	payload, err := store.GetIncident(incident.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(payload, &incident); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewManager(manager.root, store, 12*time.Second)
	if err != nil {
		t.Fatalf("restore active incidents: %v", err)
	}
	if active := restarted.ActiveIncidents(); len(active) != 1 || active[0].ID != incident.ID {
		t.Fatalf("restored active incident index = %+v", active)
	}
	manager = restarted
	for _, side := range []SideEvidence{incident.Left, incident.Right} {
		if len(side.Artifacts) != 4 {
			t.Fatalf("client %s has %d artifacts, want 4", side.Client, len(side.Artifacts))
		}
		for _, artifact := range side.Artifacts {
			if artifact.Status != "captured" || artifact.File == "" {
				t.Fatalf("artifact not captured: %+v", artifact)
			}
			if _, err := os.Stat(filepath.Join(manager.root, filepath.FromSlash(artifact.File))); err != nil {
				t.Fatalf("captured file %q missing: %v", artifact.File, err)
			}
			if artifact.Kind == "raw-transactions" {
				payload, err := os.ReadFile(filepath.Join(manager.root, filepath.FromSlash(artifact.File)))
				if err != nil {
					t.Fatal(err)
				}
				var transactions []RawTransaction
				if err := json.Unmarshal(payload, &transactions); err != nil {
					t.Fatal(err)
				}
				if len(transactions) != 1 || transactions[0].Raw != "0xdeadbeef" {
					t.Fatalf("unexpected raw transaction capture: %+v", transactions)
				}
			}
		}
	}

	transition.State = "resolved"
	transition.Status.MismatchDuration = 14 * time.Second
	resolved, _, err := manager.Handle(transition, detected.Add(2*time.Second))
	if err != nil {
		t.Fatalf("Handle(resolved) error = %v", err)
	}
	if resolved.Status != "resolved" || len(resolved.Events) != 2 {
		t.Fatalf("unexpected resolved incident: %+v", resolved)
	}
	if active := manager.ActiveIncidents(); len(active) != 0 {
		t.Fatalf("resolved incident remained active: %+v", active)
	}
}

func TestIncidentIDDisambiguatesSanitizedPairNames(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	first := incidentID(now, "client/a")
	second := incidentID(now, "client-a")
	if first == second {
		t.Fatalf("incidentID() collided for distinct pair names: %q", first)
	}
	if !validIncidentID.MatchString(first) || !validIncidentID.MatchString(second) {
		t.Fatalf("incident IDs do not satisfy the artifact path format: %q, %q", first, second)
	}
}

func pairObservations(rpcURL string) (collectors.Observation, collectors.Observation) {
	return collectors.Observation{
		Client: collectors.ClientConfig{Pair: "pair-a", Name: "client-a", RPCURL: rpcURL},
		Head:   collectors.Head{Number: 1, Hash: "0xabc", StateRoot: "0x111"},
		Up:     true,
	}, collectors.Observation{
		Client: collectors.ClientConfig{Pair: "pair-a", Name: "client-b", RPCURL: rpcURL},
		Head:   collectors.Head{Number: 1, Hash: "0xdef", StateRoot: "0x222"},
		Up:     true,
	}
}
