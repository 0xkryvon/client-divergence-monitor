package capture

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"fork-sentinel/collectors"
	"fork-sentinel/detectors"
	"fork-sentinel/storage"
)

type Artifact struct {
	Kind   string `json:"kind"`
	Status string `json:"status"`
	File   string `json:"file,omitempty"`
	Error  string `json:"error,omitempty"`
}

type RawTransaction struct {
	Hash  string `json:"hash"`
	Raw   string `json:"raw,omitempty"`
	Error string `json:"error,omitempty"`
}

type SideEvidence struct {
	Client    string                     `json:"client"`
	Head      collectors.Head            `json:"head"`
	Beacon    *collectors.BeaconSnapshot `json:"beacon,omitempty"`
	Artifacts []Artifact                 `json:"artifacts"`
}

type Event struct {
	Type     string    `json:"type"`
	At       time.Time `json:"at"`
	Reason   string    `json:"reason"`
	Duration string    `json:"duration,omitempty"`
}

type Incident struct {
	ID                 string       `json:"id"`
	Pair               string       `json:"pair"`
	Status             string       `json:"status"`
	Reason             string       `json:"reason"`
	DisagreementWindow string       `json:"disagreement_window"`
	StartedAt          time.Time    `json:"started_at"`
	DetectedAt         time.Time    `json:"detected_at"`
	ResolvedAt         *time.Time   `json:"resolved_at,omitempty"`
	Left               SideEvidence `json:"left"`
	Right              SideEvidence `json:"right"`
	Events             []Event      `json:"events"`
}

type Manager struct {
	mu      sync.Mutex
	wg      sync.WaitGroup
	root    string
	store   *storage.Store
	window  time.Duration
	active  map[string]Incident
	all     map[string]Incident
	pending map[string]bool
	done    map[string]chan struct{}
}

func NewManager(root string, store *storage.Store, window time.Duration) (*Manager, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, fmt.Errorf("create capture directory: %w", err)
	}
	manager := &Manager{
		root:    root,
		store:   store,
		window:  window,
		active:  make(map[string]Incident),
		all:     make(map[string]Incident),
		pending: make(map[string]bool),
		done:    make(map[string]chan struct{}),
	}
	openIncidents, err := store.ListOpenIncidents()
	if err != nil {
		return nil, fmt.Errorf("load active incidents: %w", err)
	}
	for _, payload := range openIncidents {
		var incident Incident
		if err := json.Unmarshal(payload, &incident); err != nil {
			return nil, fmt.Errorf("decode stored active incident: %w", err)
		}
		manager.active[incident.Pair] = incident
	}
	return manager, nil
}

func (m *Manager) Handle(transition detectors.Transition, now time.Time) (Incident, <-chan struct{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch transition.State {
	case "diverged":
		if _, exists := m.active[transition.Status.Pair]; exists {
			return Incident{}, nil, fmt.Errorf("pair %s already has an active incident", transition.Status.Pair)
		}
		incident := Incident{
			ID:                 incidentID(now, transition.Status.Pair),
			Pair:               transition.Status.Pair,
			Status:             "active",
			Reason:             transition.Status.Reason,
			DisagreementWindow: m.window.String(),
			StartedAt:          transition.Status.Since,
			DetectedAt:         now.UTC(),
			Left:               sideFromObservation(transition.Status.Left),
			Right:              sideFromObservation(transition.Status.Right),
			Events: []Event{{
				Type:     "diverged",
				At:       now.UTC(),
				Reason:   transition.Status.Reason,
				Duration: transition.Status.MismatchDuration.String(),
			}},
		}
		incident.Left.Artifacts = pendingArtifacts()
		incident.Right.Artifacts = pendingArtifacts()
		m.active[incident.Pair] = incident
		persistErr := m.persist(incident)
		eventErr := m.persistEvent(incident, incident.Events[0])
		var done <-chan struct{}
		if persistErr == nil {
			captureDone := make(chan struct{})
			done = captureDone
			m.done[incident.ID] = captureDone
			m.all[incident.ID] = incident
			m.pending[incident.ID] = true
			m.wg.Add(1)
			go m.captureAndPersist(incident.ID, transition.Status)
		}
		return incident, done, errors.Join(persistErr, eventErr)
	case "resolved":
		incident, exists := m.active[transition.Status.Pair]
		if !exists {
			return Incident{}, nil, fmt.Errorf("pair %s has no active incident to resolve", transition.Status.Pair)
		}
		resolvedAt := now.UTC()
		incident.Status = "resolved"
		incident.ResolvedAt = &resolvedAt
		incident.Events = append(incident.Events, Event{
			Type:     "resolved",
			At:       resolvedAt,
			Reason:   transition.Status.Reason,
			Duration: transition.Status.MismatchDuration.String(),
		})
		m.active[incident.Pair] = incident
		if m.pending[incident.ID] {
			m.all[incident.ID] = incident
		}
		persistErr := m.persist(incident)
		eventErr := m.persistEvent(incident, incident.Events[len(incident.Events)-1])
		delete(m.active, incident.Pair)
		if !m.pending[incident.ID] {
			delete(m.all, incident.ID)
		}
		return incident, m.done[incident.ID], errors.Join(persistErr, eventErr)
	default:
		return Incident{}, nil, fmt.Errorf("unknown detector transition %q", transition.State)
	}
}

func (m *Manager) captureAndPersist(incidentID string, status detectors.PairStatus) {
	defer m.wg.Done()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	type result struct {
		side      string
		artifacts []Artifact
		err       error
	}
	results := make(chan result, 2)
	go func() {
		artifacts, err := m.captureSide(ctx, incidentID, "left", status.Left)
		results <- result{side: "left", artifacts: artifacts, err: err}
	}()
	go func() {
		artifacts, err := m.captureSide(ctx, incidentID, "right", status.Right)
		results <- result{side: "right", artifacts: artifacts, err: err}
	}()
	var failures []error
	for range 2 {
		captured := <-results
		if captured.err != nil {
			failures = append(failures, captured.err)
		}
		m.mu.Lock()
		incident, exists := m.all[incidentID]
		if exists {
			if captured.side == "left" {
				incident.Left.Artifacts = captured.artifacts
			} else {
				incident.Right.Artifacts = captured.artifacts
			}
			m.all[incidentID] = incident
			if incident.Status == "active" {
				m.active[incident.Pair] = incident
			}
			if err := m.persist(incident); err != nil {
				failures = append(failures, err)
			}
		}
		m.mu.Unlock()
	}
	if err := errors.Join(failures...); err != nil {
		slog.Error("capture incident artifacts", "incident_id", incidentID, "error", err)
	}
	m.mu.Lock()
	delete(m.pending, incidentID)
	delete(m.all, incidentID)
	if done := m.done[incidentID]; done != nil {
		close(done)
		delete(m.done, incidentID)
	}
	m.mu.Unlock()
}

func (m *Manager) Wait() {
	m.wg.Wait()
}

func (m *Manager) ActiveIncidents() []Incident {
	m.mu.Lock()
	defer m.mu.Unlock()

	incidents := make([]Incident, 0, len(m.active))
	for _, incident := range m.active {
		incidents = append(incidents, incident)
	}
	return incidents
}

func (m *Manager) GetIncident(id string) (Incident, error) {
	payload, err := m.store.GetIncident(id)
	if err != nil {
		return Incident{}, err
	}
	var incident Incident
	if err := json.Unmarshal(payload, &incident); err != nil {
		return Incident{}, fmt.Errorf("decode stored incident: %w", err)
	}
	return incident, nil
}

func pendingArtifacts() []Artifact {
	return []Artifact{
		{Kind: "block", Status: "pending"},
		{Kind: "logs", Status: "pending"},
		{Kind: "trace", Status: "pending"},
		{Kind: "raw-transactions", Status: "pending"},
	}
}

func (m *Manager) captureSide(ctx context.Context, incidentID, side string, observation collectors.Observation) ([]Artifact, error) {
	if observation.Head.Hash == "" {
		return []Artifact{{Kind: "block", Status: "failed", Error: "head hash is empty"}}, fmt.Errorf("%s client has no block hash to capture", side)
	}
	rpc := collectors.NewRPCClient(observation.Client.RPCURL, 15*time.Second)
	requestCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	requests := []struct {
		kind   string
		method string
		params any
	}{
		{kind: "block", method: "eth_getBlockByHash", params: []any{observation.Head.Hash, true}},
		{kind: "logs", method: "eth_getLogs", params: []any{map[string]string{"blockHash": observation.Head.Hash}}},
		{kind: "trace", method: "debug_traceBlockByHash", params: []any{observation.Head.Hash, map[string]string{"tracer": "callTracer"}}},
	}
	artifacts := make([]Artifact, 0, len(requests))
	var failures []error
	var blockResponse []byte
	rawTransactionsCaptured := false
	for _, request := range requests {
		raw, err := rpc.CallRaw(requestCtx, request.method, request.params)
		if err == nil && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			err = fmt.Errorf("client returned null for %s", request.method)
		}
		if err != nil {
			artifacts = append(artifacts, Artifact{Kind: request.kind, Status: "failed", Error: err.Error()})
			failures = append(failures, fmt.Errorf("%s %s capture: %w", observation.Client.Name, request.kind, err))
			continue
		}
		if request.kind == "block" {
			blockResponse = raw
		}
		file := filepath.Join(incidentID, side, request.kind+".json")
		if err := writeArtifact(filepath.Join(m.root, file), raw); err != nil {
			artifacts = append(artifacts, Artifact{Kind: request.kind, Status: "failed", Error: err.Error()})
			failures = append(failures, fmt.Errorf("write %s capture: %w", file, err))
			continue
		}
		artifacts = append(artifacts, Artifact{Kind: request.kind, Status: "captured", File: filepath.ToSlash(file)})
		if request.kind == "block" {
			rawArtifact, rawErr := m.captureRawTransactions(requestCtx, rpc, incidentID, side, blockResponse)
			artifacts = append(artifacts, rawArtifact)
			rawTransactionsCaptured = true
			if rawErr != nil {
				failures = append(failures, rawErr)
			}
		}
	}
	if !rawTransactionsCaptured {
		rawArtifact, rawErr := m.captureRawTransactions(requestCtx, rpc, incidentID, side, blockResponse)
		artifacts = append(artifacts, rawArtifact)
		if rawErr != nil {
			failures = append(failures, rawErr)
		}
	}
	return artifacts, errors.Join(failures...)
}

func (m *Manager) captureRawTransactions(
	ctx context.Context,
	rpc *collectors.RPCClient,
	incidentID string,
	side string,
	blockResponse []byte,
) (Artifact, error) {
	if len(blockResponse) == 0 {
		return Artifact{Kind: "raw-transactions", Status: "failed", Error: "block data unavailable"}, fmt.Errorf("%s raw transaction capture requires block data", side)
	}
	var block struct {
		Transactions []json.RawMessage `json:"transactions"`
	}
	if err := json.Unmarshal(blockResponse, &block); err != nil {
		return Artifact{Kind: "raw-transactions", Status: "failed", Error: err.Error()}, fmt.Errorf("decode block transactions: %w", err)
	}
	if len(block.Transactions) > 1000 {
		err := fmt.Errorf("block has %d transactions; capture limit is 1000", len(block.Transactions))
		return Artifact{Kind: "raw-transactions", Status: "failed", Error: err.Error()}, err
	}
	transactions := make([]RawTransaction, len(block.Transactions))
	semaphore := make(chan struct{}, 8)
	var workers sync.WaitGroup
	for index, transaction := range block.Transactions {
		var tx struct {
			Hash string `json:"hash"`
		}
		if err := json.Unmarshal(transaction, &tx); err != nil || tx.Hash == "" {
			transactions[index].Error = "block transaction is missing a hash"
			continue
		}
		transactions[index].Hash = tx.Hash
		workers.Add(1)
		go func(index int, hash string) {
			defer workers.Done()
			select {
			case semaphore <- struct{}{}:
				defer func() { <-semaphore }()
			case <-ctx.Done():
				transactions[index].Error = ctx.Err().Error()
				return
			}
			raw, err := rpc.CallRaw(ctx, "eth_getRawTransactionByHash", []any{hash})
			if err != nil {
				transactions[index].Error = err.Error()
				return
			}
			if err := json.Unmarshal(raw, &transactions[index].Raw); err != nil || transactions[index].Raw == "" {
				transactions[index].Error = "client returned no raw transaction"
			}
		}(index, tx.Hash)
	}
	workers.Wait()

	failures := 0
	for _, transaction := range transactions {
		if transaction.Error != "" {
			failures++
		}
	}
	payload, err := json.MarshalIndent(transactions, "", "  ")
	if err != nil {
		return Artifact{Kind: "raw-transactions", Status: "failed", Error: err.Error()}, fmt.Errorf("encode raw transactions: %w", err)
	}
	file := filepath.Join(incidentID, side, "raw-transactions.json")
	if err := writeArtifact(filepath.Join(m.root, file), payload); err != nil {
		return Artifact{Kind: "raw-transactions", Status: "failed", Error: err.Error()}, err
	}
	artifact := Artifact{Kind: "raw-transactions", Status: "captured", File: filepath.ToSlash(file)}
	if failures > 0 {
		artifact.Status = "partial"
		artifact.Error = fmt.Sprintf("%d of %d raw transactions could not be captured", failures, len(transactions))
		return artifact, errors.New(artifact.Error)
	}
	return artifact, nil
}

func sideFromObservation(observation collectors.Observation) SideEvidence {
	side := SideEvidence{
		Client: observation.Client.Name,
		Head:   observation.Head,
	}
	if observation.Client.BeaconURL != "" && observation.BeaconUp {
		beacon := observation.Beacon
		side.Beacon = &beacon
	}
	return side
}

func (m *Manager) persist(incident Incident) error {
	payload, err := json.MarshalIndent(incident, "", "  ")
	if err != nil {
		return fmt.Errorf("encode incident: %w", err)
	}
	path := filepath.Join(m.root, incident.ID, "incident.json")
	fileErr := writeArtifact(path, payload)
	resolvedAt := ""
	if incident.ResolvedAt != nil {
		resolvedAt = incident.ResolvedAt.UTC().Format(time.RFC3339Nano)
	}
	dbErr := m.store.SaveIncident(storage.IncidentRecord{
		ID:         incident.ID,
		Pair:       incident.Pair,
		Status:     incident.Status,
		Reason:     incident.Reason,
		StartedAt:  incident.StartedAt.UTC().Format(time.RFC3339Nano),
		ResolvedAt: resolvedAt,
		Payload:    payload,
	})
	return errors.Join(fileErr, dbErr)
}

func (m *Manager) persistEvent(incident Incident, event Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode incident event: %w", err)
	}
	return m.store.AppendIncidentEvent(
		incident.ID,
		event.Type,
		event.At.UTC().Format(time.RFC3339Nano),
		payload,
	)
}

func writeArtifact(path string, payload []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("create evidence directory: %w", err)
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, payload, 0600); err != nil {
		return fmt.Errorf("write evidence file: %w", err)
	}
	if err := os.Rename(temporary, path); err != nil {
		return fmt.Errorf("publish evidence file: %w", err)
	}
	return nil
}

var unsafeName = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)
var validIncidentID = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{9}Z-[a-zA-Z0-9_-]+$`)

func safeName(value string) string {
	name := strings.Trim(unsafeName.ReplaceAllString(value, "-"), "-")
	if name == "" {
		return "pair"
	}
	return name
}

func incidentID(now time.Time, pair string) string {
	digest := sha256.Sum256([]byte(pair))
	return fmt.Sprintf(
		"%s-%s-%s",
		now.UTC().Format("20060102T150405.000000000Z"),
		safeName(pair),
		hex.EncodeToString(digest[:8]),
	)
}

func (m *Manager) ArtifactPath(incidentID, side, kind string) (string, error) {
	if !validIncidentID.MatchString(incidentID) {
		return "", os.ErrNotExist
	}
	if side != "left" && side != "right" {
		return "", os.ErrNotExist
	}
	if kind != "block" && kind != "logs" && kind != "trace" && kind != "raw-transactions" {
		return "", os.ErrNotExist
	}
	path := filepath.Join(m.root, incidentID, side, kind+".json")
	if _, err := os.Stat(path); err != nil {
		return "", err
	}
	return path, nil
}
