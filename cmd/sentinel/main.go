package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"fork-sentinel/alerts"
	"fork-sentinel/capture"
	"fork-sentinel/collectors"
	"fork-sentinel/detectors"
	"fork-sentinel/replay"
	"fork-sentinel/storage"
	"fork-sentinel/web"
)

type config struct {
	ListenAddr           string                    `json:"listen_addr"`
	PollInterval         string                    `json:"poll_interval"`
	DisagreementWindow   string                    `json:"disagreement_window"`
	ObservationRetention string                    `json:"observation_retention"`
	CaptureDir           string                    `json:"capture_dir"`
	DatabasePath         string                    `json:"database_path"`
	WebhookURL           string                    `json:"webhook_url,omitempty"`
	Clients              []collectors.ClientConfig `json:"clients"`
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "replay" {
		if err := runReplay(os.Args[2:], os.Stdout); err != nil {
			slog.Error("replay failed", "error", err)
			os.Exit(1)
		}
		return
	}
	runServer()
}

func runServer() {
	configPath := flag.String("config", "config.json", "path to the JSON configuration file")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	disagreementWindow, _ := time.ParseDuration(cfg.DisagreementWindow)
	observationRetention, _ := time.ParseDuration(cfg.ObservationRetention)
	database, err := storage.Open(cfg.DatabasePath)
	if err != nil {
		slog.Error("open storage", "error", err)
		os.Exit(1)
	}
	if _, err := database.PruneObservations(time.Now().Add(-observationRetention)); err != nil {
		slog.Error("prune expired head observations", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := database.Close(); err != nil {
			slog.Error("close storage", "error", err)
		}
	}()
	incidentManager, err := capture.NewManager(cfg.CaptureDir, database, disagreementWindow)
	if err != nil {
		slog.Error("initialize incident capture", "error", err)
		os.Exit(1)
	}
	var webhook *alerts.Webhook
	var alertWorkers sync.WaitGroup
	if cfg.WebhookURL != "" {
		webhook = alerts.NewWebhook(cfg.WebhookURL, 5*time.Second)
	} else {
		slog.Info("webhook alerts disabled")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	registry := collectors.NewRegistry(cfg.Clients)
	detector := detectors.NewHeadDetector(disagreementWindow)
	for _, incident := range incidentManager.ActiveIncidents() {
		detector.RestoreActive(detectorStatus(incident, cfg.Clients))
	}
	handler, err := newHandler(registry, detector, database, incidentManager)
	if err != nil {
		slog.Error("initialize HTTP handlers", "error", err)
		os.Exit(1)
	}
	server := &http.Server{
		Addr:              cfg.ListenAddr,
		ReadHeaderTimeout: 5 * time.Second,
		Handler:           handler,
	}
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("metrics server listening", "address", cfg.ListenAddr)
		serverErr <- server.ListenAndServe()
	}()

	interval, _ := time.ParseDuration(cfg.PollInterval)
	pollAll(ctx, cfg.Clients, registry, detector, database, incidentManager, webhook, &alertWorkers)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	pruneTicker := time.NewTicker(time.Hour)
	defer pruneTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Shutdown(shutdownCtx); err != nil {
				slog.Error("shut down metrics server", "error", err)
			}
			incidentManager.Wait()
			alertWorkers.Wait()
			return
		case err := <-serverErr:
			if !errors.Is(err, http.ErrServerClosed) {
				slog.Error("metrics server failed", "error", err)
				os.Exit(1)
			}
		case <-pruneTicker.C:
			if deleted, err := database.PruneObservations(time.Now().Add(-observationRetention)); err != nil {
				slog.Error("prune expired head observations", "error", err)
			} else if deleted > 0 {
				slog.Info("pruned expired head observations", "count", deleted)
			}
		case <-ticker.C:
			pollAll(ctx, cfg.Clients, registry, detector, database, incidentManager, webhook, &alertWorkers)
		}
	}
}

func loadConfig(path string) (config, error) {
	file, err := os.Open(path)
	if err != nil {
		return config{}, fmt.Errorf("open %s: %w", path, err)
	}
	defer file.Close()

	var cfg config
	if err := json.NewDecoder(file).Decode(&cfg); err != nil {
		return config{}, fmt.Errorf("decode %s: %w", path, err)
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:9464"
	}
	if cfg.DisagreementWindow == "" {
		cfg.DisagreementWindow = "12s"
	}
	if cfg.ObservationRetention == "" {
		cfg.ObservationRetention = "336h"
	}
	if cfg.CaptureDir == "" {
		cfg.CaptureDir = "data/incidents"
	}
	if cfg.DatabasePath == "" {
		cfg.DatabasePath = "data/sentinel.sqlite"
	}
	interval, err := time.ParseDuration(cfg.PollInterval)
	if err != nil || interval < time.Second {
		return config{}, fmt.Errorf("poll_interval must be at least 1s")
	}
	window, err := time.ParseDuration(cfg.DisagreementWindow)
	if err != nil || window <= 0 {
		return config{}, fmt.Errorf("disagreement_window must be a positive duration")
	}
	retention, err := time.ParseDuration(cfg.ObservationRetention)
	if err != nil || retention <= 0 {
		return config{}, fmt.Errorf("observation_retention must be a positive duration")
	}
	if len(cfg.Clients) != 4 {
		return config{}, fmt.Errorf("configure exactly four clients across two pairs")
	}
	pairs := make(map[string]map[string]bool)
	for _, client := range cfg.Clients {
		if strings.TrimSpace(client.Pair) == "" || strings.TrimSpace(client.Name) == "" {
			return config{}, fmt.Errorf("each client must have a non-empty pair and name")
		}
		if !validHTTPURL(client.RPCURL) {
			return config{}, fmt.Errorf("client %s/%s rpc_url must use http or https", client.Pair, client.Name)
		}
		if client.BeaconURL != "" && !validHTTPURL(client.BeaconURL) {
			return config{}, fmt.Errorf("client %s/%s beacon_url must use http or https", client.Pair, client.Name)
		}
		if pairs[client.Pair] == nil {
			pairs[client.Pair] = make(map[string]bool)
		}
		if pairs[client.Pair][client.Name] {
			return config{}, fmt.Errorf("duplicate client %s/%s", client.Pair, client.Name)
		}
		pairs[client.Pair][client.Name] = true
	}
	if len(pairs) != 2 {
		return config{}, fmt.Errorf("configure exactly two distinct client pairs")
	}
	for pair, clients := range pairs {
		if len(clients) != 2 {
			return config{}, fmt.Errorf("pair %s must contain exactly two clients", pair)
		}
		var beaconConfigured *bool
		for _, client := range cfg.Clients {
			if client.Pair != pair {
				continue
			}
			configured := client.BeaconURL != ""
			if beaconConfigured != nil && *beaconConfigured != configured {
				return config{}, fmt.Errorf("both clients in pair %s must either configure beacon_url or omit it", pair)
			}
			beaconConfigured = &configured
		}
	}
	if cfg.WebhookURL != "" && !validHTTPURL(cfg.WebhookURL) {
		return config{}, fmt.Errorf("webhook_url must use http or https")
	}
	return cfg, nil
}

func validHTTPURL(value string) bool {
	parsed, err := url.Parse(value)
	return err == nil &&
		parsed.IsAbs() &&
		(parsed.Scheme == "http" || parsed.Scheme == "https") &&
		parsed.Hostname() != ""
}

func newHandler(registry *collectors.Registry, detector *detectors.HeadDetector, database *storage.Store, incidents *capture.Manager) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		registry.WritePrometheus(w)
		detector.WritePrometheus(w)
	})
	mux.HandleFunc("GET /api/incidents", func(w http.ResponseWriter, r *http.Request) {
		incidents, err := database.ListIncidents(200)
		if err != nil {
			http.Error(w, "could not load incidents", http.StatusInternalServerError)
			slog.Error("list incidents", "error", err)
			return
		}
		writeJSON(w, incidents)
	})
	mux.HandleFunc("GET /api/incidents/{id}", func(w http.ResponseWriter, r *http.Request) {
		incident, err := database.GetIncident(r.PathValue("id"))
		if errors.Is(err, storage.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "could not load incident", http.StatusInternalServerError)
			slog.Error("get incident", "error", err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(incident)
	})
	mux.HandleFunc("GET /api/incidents/{id}/artifacts/{side}/{kind}", func(w http.ResponseWriter, r *http.Request) {
		path, err := incidents.ArtifactPath(r.PathValue("id"), r.PathValue("side"), r.PathValue("kind"))
		if errors.Is(err, os.ErrNotExist) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "could not load evidence", http.StatusInternalServerError)
			slog.Error("resolve incident evidence path", "error", err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		http.ServeFile(w, r, path)
	})
	dashboard, err := web.Handler()
	if err != nil {
		return nil, err
	}
	mux.Handle("/", dashboard)
	return mux, nil
}

func writeJSON(w http.ResponseWriter, values [][]byte) {
	raw := make([]json.RawMessage, len(values))
	for i, value := range values {
		raw[i] = json.RawMessage(value)
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(raw); err != nil {
		slog.Error("write JSON response", "error", err)
	}
}

func pollAll(
	ctx context.Context,
	clients []collectors.ClientConfig,
	registry *collectors.Registry,
	detector *detectors.HeadDetector,
	database *storage.Store,
	incidentManager *capture.Manager,
	webhook *alerts.Webhook,
	alertWorkers *sync.WaitGroup,
) {
	results := make(chan pollResult, len(clients))
	for _, client := range clients {
		go func(client collectors.ClientConfig) {
			result := pollResult{client: client}
			requestCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			result.head, result.err = collectors.NewRPCClient(client.RPCURL, 5*time.Second).LatestHead(requestCtx)
			cancel()
			if client.BeaconURL != "" {
				beaconCtx, beaconCancel := context.WithTimeout(ctx, 5*time.Second)
				result.beacon, result.beaconErr = collectors.NewBeaconClient(client.BeaconURL, 5*time.Second).Snapshot(beaconCtx)
				beaconCancel()
			}
			results <- result
		}(client)
	}
	pollResults := make([]pollResult, 0, len(clients))
	for range clients {
		pollResults = append(pollResults, <-results)
	}
	observedAt := time.Now().UTC()
	for _, result := range pollResults {
		registry.Record(result.client, result.head, result.err, observedAt)
		registry.RecordBeacon(result.client, result.beacon, result.beaconErr)
		if result.err != nil {
			slog.Error("head poll failed", "pair", result.client.Pair, "client", result.client.Name, "error", result.err)
		} else {
			slog.Info("head observed",
				"pair", result.client.Pair,
				"client", result.client.Name,
				"number", result.head.Number,
				"hash", result.head.Hash,
				"state_root", result.head.StateRoot,
				"block_timestamp", result.head.Timestamp,
			)
		}
		if result.beaconErr != nil {
			slog.Error("Beacon API poll failed", "pair", result.client.Pair, "client", result.client.Name, "error", result.beaconErr)
		}
		current := findObservation(registry.Snapshot(), result.client.Pair, result.client.Name)
		record := storage.ObservationRecord{
			Pair:                  result.client.Pair,
			Client:                result.client.Name,
			ObservedAt:            observedAt,
			Up:                    result.err == nil,
			BlockNumber:           current.Head.Number,
			BlockHash:             current.Head.Hash,
			ParentHash:            current.Head.ParentHash,
			StateRoot:             current.Head.StateRoot,
			BeaconUp:              current.BeaconUp,
			BeaconSlot:            current.Beacon.Slot,
			BeaconRoot:            current.Beacon.Root,
			BeaconStateRoot:       current.Beacon.StateRoot,
			FinalizedEpoch:        current.Beacon.FinalizedEpoch,
			CurrentJustifiedEpoch: current.Beacon.CurrentJustifiedEpoch,
		}
		if result.err != nil {
			record.Error = result.err.Error()
		}
		if result.beaconErr != nil {
			record.BeaconError = result.beaconErr.Error()
		}
		record.FinalityLag = current.Beacon.FinalityLagEpochs()
		if err := database.RecordObservation(record); err != nil {
			slog.Error("persist head observation", "pair", result.client.Pair, "client", result.client.Name, "error", err)
		}
	}
	_, transitions := detector.Evaluate(registry.Snapshot(), observedAt)
	for _, transition := range transitions {
		status := transition.Status
		attrs := []any{
			"pair", status.Pair,
			"reason", status.Reason,
			"duration", status.MismatchDuration,
			"left_client", status.Left.Client.Name,
			"left_number", status.Left.Head.Number,
			"left_hash", status.Left.Head.Hash,
			"left_state_root", status.Left.Head.StateRoot,
			"right_client", status.Right.Client.Name,
			"right_number", status.Right.Head.Number,
			"right_hash", status.Right.Head.Hash,
			"right_state_root", status.Right.Head.StateRoot,
		}
		if transition.State == "diverged" {
			slog.Warn("sustained client disagreement", attrs...)
		} else {
			slog.Info("client disagreement resolved", attrs...)
		}
		incident, captureDone, captureErr := incidentManager.Handle(transition, observedAt)
		if captureErr != nil {
			slog.Error("persist incident evidence", "pair", status.Pair, "incident_id", incident.ID, "error", captureErr)
		}
		if webhook != nil && incident.ID != "" {
			alertWorkers.Add(1)
			go func(incident capture.Incident, captureDone <-chan struct{}, eventType, pair string) {
				defer alertWorkers.Done()
				waitCtx, cancelWait := context.WithTimeout(context.Background(), 55*time.Second)
				if captureDone != nil {
					select {
					case <-captureDone:
					case <-waitCtx.Done():
						slog.Error("wait for incident evidence before alert", "pair", pair, "incident_id", incident.ID, "error", waitCtx.Err())
					}
				}
				cancelWait()
				if captured, err := incidentManager.GetIncident(incident.ID); err != nil {
					slog.Error("load incident for alert", "pair", pair, "incident_id", incident.ID, "error", err)
				} else {
					incident = captured
				}
				eventCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := webhook.Notify(eventCtx, alerts.Event{
					Type:     eventType,
					At:       time.Now().UTC(),
					Incident: incident,
				}); err != nil {
					slog.Error("send incident alert", "pair", pair, "incident_id", incident.ID, "error", err)
				}
			}(incident, captureDone, transition.State, status.Pair)
		}
	}
}

func findObservation(observations []collectors.Observation, pair, name string) collectors.Observation {
	for _, observation := range observations {
		if observation.Client.Pair == pair && observation.Client.Name == name {
			return observation
		}
	}
	return collectors.Observation{}
}

func detectorStatus(incident capture.Incident, clients []collectors.ClientConfig) detectors.PairStatus {
	left := restoredObservation(incident.Pair, incident.Left, clients)
	right := restoredObservation(incident.Pair, incident.Right, clients)
	return detectors.PairStatus{
		Pair:         incident.Pair,
		Reason:       incident.Reason,
		Since:        incident.StartedAt,
		Disagreement: true,
		Left:         left,
		Right:        right,
	}
}

func restoredObservation(pair string, side capture.SideEvidence, clients []collectors.ClientConfig) collectors.Observation {
	observation := collectors.Observation{
		Client: collectors.ClientConfig{Pair: pair, Name: side.Client},
		Head:   side.Head,
	}
	for _, client := range clients {
		if client.Pair == pair && client.Name == side.Client {
			observation.Client = client
			break
		}
	}
	if side.Beacon != nil {
		observation.Beacon = *side.Beacon
	}
	return observation
}

type pollResult struct {
	client    collectors.ClientConfig
	head      collectors.Head
	err       error
	beacon    collectors.BeaconSnapshot
	beaconErr error
}

func runReplay(args []string, output io.Writer) error {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	scenario := flags.String("scenario", "", "injected fault: short-reorg, sustained-split, or state-root-split")
	incidentPath := flags.String("incident", "", "path to a captured incident.json")
	targetRPC := flags.String("target-rpc", "", "loopback execution RPC at the captured parent block")
	side := flags.String("side", "left", "captured client side to replay: left or right")
	pollInterval := flags.Duration("poll-interval", 2*time.Second, "simulated poll interval")
	window := flags.Duration("window", 12*time.Second, "disagreement tolerance")
	if err := flags.Parse(args); err != nil {
		return err
	}
	var result replay.Result
	if *incidentPath != "" {
		payload, err := os.ReadFile(*incidentPath)
		if err != nil {
			return fmt.Errorf("read captured incident: %w", err)
		}
		var incident capture.Incident
		if err := json.Unmarshal(payload, &incident); err != nil {
			return fmt.Errorf("decode captured incident: %w", err)
		}
		result, err = replay.ReplayIncident(incident)
		if err != nil {
			return err
		}
		if *targetRPC != "" {
			evidence, err := replaySide(incident, *side)
			if err != nil {
				return err
			}
			var rawArtifact *capture.Artifact
			for index := range evidence.Artifacts {
				if evidence.Artifacts[index].Kind == "raw-transactions" {
					rawArtifact = &evidence.Artifacts[index]
					break
				}
			}
			if rawArtifact == nil || rawArtifact.Status != "captured" {
				return fmt.Errorf("incident has no complete raw-transactions artifact for %s", *side)
			}
			expectedArtifactPath := filepath.Join(incident.ID, *side, "raw-transactions.json")
			if !filepath.IsLocal(rawArtifact.File) || filepath.Clean(rawArtifact.File) != expectedArtifactPath {
				return fmt.Errorf("incident contains an unsafe raw-transactions path")
			}
			root := filepath.Dir(filepath.Dir(*incidentPath))
			rawPath := filepath.Join(root, filepath.FromSlash(rawArtifact.File))
			rawPayload, err := os.ReadFile(rawPath)
			if err != nil {
				return fmt.Errorf("read raw-transactions artifact: %w", err)
			}
			var transactions []capture.RawTransaction
			if err := json.Unmarshal(rawPayload, &transactions); err != nil {
				return fmt.Errorf("decode raw-transactions artifact: %w", err)
			}
			rawTransactions := make([]string, len(transactions))
			for index, transaction := range transactions {
				if transaction.Error != "" {
					return fmt.Errorf("raw transaction %s was not captured: %s", transaction.Hash, transaction.Error)
				}
				rawTransactions[index] = transaction.Raw
			}
			replayCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			submissions, submitErr := replay.SubmitRawTransactions(
				replayCtx,
				*targetRPC,
				evidence.Head.ParentHash,
				rawTransactions,
			)
			cancel()
			result.TransactionsSubmitted = len(submissions)
			for _, submission := range submissions {
				result.TransactionHashes = append(result.TransactionHashes, submission.TransactionHash)
			}
			if submitErr != nil {
				if encodeErr := writeReplayResult(output, result); encodeErr != nil {
					return errors.Join(submitErr, encodeErr)
				}
				return submitErr
			}
		} else if *side != "left" && *side != "right" {
			return fmt.Errorf("--side must be left or right")
		}
	} else {
		if *scenario == "" || *targetRPC != "" {
			return fmt.Errorf("provide --scenario or --incident")
		}
		var err error
		result, err = replay.RunInjectedScenario(*scenario, *pollInterval, *window)
		if err != nil {
			return err
		}
	}
	return writeReplayResult(output, result)
}

func replaySide(incident capture.Incident, side string) (capture.SideEvidence, error) {
	switch side {
	case "left":
		return incident.Left, nil
	case "right":
		return incident.Right, nil
	default:
		return capture.SideEvidence{}, fmt.Errorf("--side must be left or right")
	}
}

func writeReplayResult(output io.Writer, result replay.Result) error {
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}
