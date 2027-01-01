package storage

import (
	"errors"
	"testing"
	"time"
)

func TestStorePersistsObservationsAndIncidentPayloads(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.RecordObservation(ObservationRecord{
		Pair:        "pair-a",
		Client:      "client-a",
		ObservedAt:  time.Unix(100, 0),
		Up:          true,
		BlockNumber: 42,
		BlockHash:   "0xabc",
		StateRoot:   "0xdef",
	}); err != nil {
		t.Fatalf("RecordObservation() error = %v", err)
	}
	if err := store.RecordObservation(ObservationRecord{
		Pair:       "pair-a",
		Client:     "client-a",
		ObservedAt: time.Unix(200, 0),
		Up:         true,
	}); err != nil {
		t.Fatalf("RecordObservation(recent) error = %v", err)
	}
	deleted, err := store.PruneObservations(time.Unix(150, 0))
	if err != nil || deleted != 1 {
		t.Fatalf("PruneObservations() = %d, %v; want one expired row", deleted, err)
	}
	record := IncidentRecord{
		ID:        "incident-1",
		Pair:      "pair-a",
		Status:    "active",
		Reason:    "block_hash",
		StartedAt: time.Unix(100, 0).UTC().Format(time.RFC3339Nano),
		Payload:   []byte(`{"id":"incident-1"}`),
	}
	if err := store.SaveIncident(record); err != nil {
		t.Fatalf("SaveIncident() error = %v", err)
	}
	if err := store.AppendIncidentEvent(record.ID, "diverged", record.StartedAt, []byte(`{"type":"diverged"}`)); err != nil {
		t.Fatalf("AppendIncidentEvent() error = %v", err)
	}

	incidents, err := store.ListIncidents(10)
	if err != nil || len(incidents) != 1 || string(incidents[0]) != string(record.Payload) {
		t.Fatalf("ListIncidents() = %q, %v", incidents, err)
	}
	if _, err := store.GetIncident("missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetIncident() error = %v, want ErrNotFound", err)
	}
	open, err := store.ListOpenIncidents()
	if err != nil || len(open) != 1 {
		t.Fatalf("ListOpenIncidents() = %d, %v", len(open), err)
	}
}
