package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fork-sentinel/capture"
	"fork-sentinel/collectors"
	"fork-sentinel/detectors"
	"fork-sentinel/storage"
)

func TestLoadConfigDefaultsAndBeaconPairValidation(t *testing.T) {
	cfg := config{
		PollInterval: "2s",
		Clients: []collectors.ClientConfig{
			{Pair: "a", Name: "a1", RPCURL: "http://localhost:8545", BeaconURL: "http://localhost:5052"},
			{Pair: "a", Name: "a2", RPCURL: "http://localhost:9545", BeaconURL: "http://localhost:6052"},
			{Pair: "b", Name: "b1", RPCURL: "http://localhost:10545"},
			{Pair: "b", Name: "b2", RPCURL: "http://localhost:11545"},
		},
	}
	path := filepath.Join(t.TempDir(), "config.json")
	writeConfig := func(value config) {
		t.Helper()
		payload, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, payload, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig(cfg)
	loaded, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig() error = %v", err)
	}
	if loaded.DisagreementWindow != "12s" || loaded.ObservationRetention != "336h" ||
		loaded.CaptureDir != "data/incidents" || loaded.DatabasePath != "data/sentinel.sqlite" {
		t.Fatalf("unexpected defaults: %+v", loaded)
	}

	cfg.Clients[1].BeaconURL = ""
	writeConfig(cfg)
	if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), "both clients") {
		t.Fatalf("loadConfig() error = %v, want asymmetric Beacon config error", err)
	}

	cfg.Clients[1].BeaconURL = "http://localhost:6052"
	cfg.Clients[0].RPCURL = "http://"
	writeConfig(cfg)
	if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), "rpc_url") {
		t.Fatalf("loadConfig() error = %v, want malformed RPC URL error", err)
	}
}

func TestHandlerServesDashboardAndIncidentAPI(t *testing.T) {
	database, err := storage.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	captureRoot := t.TempDir()
	incidentManager, err := capture.NewManager(captureRoot, database, 12*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	incidentID := "20270101T000000.000000000Z-pair-a-1234abcd"
	if err := database.SaveIncident(storage.IncidentRecord{
		ID: incidentID, Pair: "pair-a", Status: "active",
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Payload:   []byte(`{"id":"20270101T000000.000000000Z-pair-a-1234abcd","pair":"pair-a"}`),
	}); err != nil {
		t.Fatal(err)
	}
	artifactDir := filepath.Join(captureRoot, incidentID, "left")
	if err := os.MkdirAll(artifactDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(artifactDir, "block.json"), []byte(`{"hash":"0xabc"}`), 0600); err != nil {
		t.Fatal(err)
	}
	handler, err := newHandler(
		collectors.NewRegistry(nil),
		detectors.NewHeadDetector(12*time.Second),
		database,
		incidentManager,
	)
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		path       string
		statusCode int
		bodyHas    string
	}{
		{path: "/", statusCode: http.StatusOK, bodyHas: "fork-sentinel incidents"},
		{path: "/api/incidents", statusCode: http.StatusOK, bodyHas: incidentID},
		{path: "/api/incidents/" + incidentID, statusCode: http.StatusOK, bodyHas: "pair-a"},
		{path: "/api/incidents/" + incidentID + "/artifacts/left/block", statusCode: http.StatusOK, bodyHas: "0xabc"},
		{path: "/healthz", statusCode: http.StatusOK, bodyHas: "ok"},
		{path: "/metrics", statusCode: http.StatusOK, bodyHas: "sentinel_pair_disagreement"},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, test.path, nil))
		if response.Code != test.statusCode || !strings.Contains(response.Body.String(), test.bodyHas) {
			t.Errorf("%s response = %d %q", test.path, response.Code, response.Body.String())
		}
	}
}

func TestReplayCommandMeasuresInjectedFault(t *testing.T) {
	var output strings.Builder
	if err := runReplay([]string{"--scenario", "sustained-split"}, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"detection_time": "12s"`) ||
		!strings.Contains(output.String(), `"detection_time_seconds": 12`) ||
		!strings.Contains(output.String(), `"reason": "block_number"`) {
		t.Fatalf("unexpected replay result: %s", output.String())
	}
}
