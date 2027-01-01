package storage

import (
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

//go:embed schema.sql
var schema string

type Store struct {
	db *sql.DB
}

var ErrNotFound = sql.ErrNoRows

type ObservationRecord struct {
	Pair                  string
	Client                string
	ObservedAt            time.Time
	Up                    bool
	Error                 string
	BeaconError           string
	BlockNumber           uint64
	BlockHash             string
	ParentHash            string
	StateRoot             string
	BeaconUp              bool
	BeaconSlot            uint64
	BeaconRoot            string
	BeaconStateRoot       string
	FinalizedEpoch        uint64
	CurrentJustifiedEpoch uint64
	FinalityLag           uint64
}

type IncidentRecord struct {
	ID         string
	Pair       string
	Status     string
	Reason     string
	StartedAt  string
	ResolvedAt string
	Payload    []byte
}

func Open(path string) (*Store, error) {
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, fmt.Errorf("create database directory: %w", err)
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, fmt.Errorf("create database file: %w", err)
		}
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("close database file: %w", err)
		}
		if err := os.Chmod(path, 0600); err != nil {
			return nil, fmt.Errorf("restrict database file permissions: %w", err)
		}
	}

	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, fmt.Errorf("open SQLite database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize SQLite schema: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) RecordObservation(record ObservationRecord) error {
	_, err := s.db.Exec(`
		INSERT INTO head_observations (
			pair, client, observed_at, up, error, block_number, block_hash, parent_hash, state_root,
			beacon_up, beacon_error, beacon_slot, beacon_root, beacon_state_root,
			finalized_epoch, current_justified_epoch, finality_lag_epochs
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		record.Pair, record.Client, record.ObservedAt.UTC().Format(time.RFC3339Nano),
		boolInt(record.Up), record.Error, int64(record.BlockNumber), record.BlockHash, record.ParentHash, record.StateRoot,
		boolInt(record.BeaconUp), record.BeaconError, int64(record.BeaconSlot), record.BeaconRoot,
		record.BeaconStateRoot, int64(record.FinalizedEpoch), int64(record.CurrentJustifiedEpoch),
		int64(record.FinalityLag))
	if err != nil {
		return fmt.Errorf("insert head observation: %w", err)
	}
	return nil
}

func (s *Store) PruneObservations(before time.Time) (int64, error) {
	result, err := s.db.Exec(
		`DELETE FROM head_observations WHERE observed_at < ?`,
		before.UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return 0, fmt.Errorf("prune head observations: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count pruned head observations: %w", err)
	}
	return deleted, nil
}

func (s *Store) SaveIncident(record IncidentRecord) error {
	_, err := s.db.Exec(`
		INSERT INTO incidents (id, pair, status, reason, started_at, resolved_at, payload)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			status=excluded.status,
			reason=excluded.reason,
			resolved_at=excluded.resolved_at,
			payload=excluded.payload`,
		record.ID, record.Pair, record.Status, record.Reason, record.StartedAt,
		record.ResolvedAt, string(record.Payload))
	if err != nil {
		return fmt.Errorf("save incident: %w", err)
	}
	return nil
}

func (s *Store) AppendIncidentEvent(incidentID, eventType, occurredAt string, payload []byte) error {
	_, err := s.db.Exec(`
		INSERT INTO incident_events (incident_id, event_type, occurred_at, payload)
		VALUES (?, ?, ?, ?)`, incidentID, eventType, occurredAt, string(payload))
	if err != nil {
		return fmt.Errorf("save incident event: %w", err)
	}
	return nil
}

func (s *Store) ListIncidents(limit int) ([][]byte, error) {
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("incident list limit must be between 1 and 1000")
	}
	rows, err := s.db.Query(`SELECT payload FROM incidents ORDER BY started_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("query incidents: %w", err)
	}
	defer rows.Close()

	var incidents [][]byte
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			return nil, fmt.Errorf("read incident payload: %w", err)
		}
		incidents = append(incidents, []byte(payload))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate incidents: %w", err)
	}
	return incidents, nil
}

func (s *Store) GetIncident(id string) ([]byte, error) {
	var payload string
	err := s.db.QueryRow(`SELECT payload FROM incidents WHERE id = ?`, id).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, sql.ErrNoRows
	}
	if err != nil {
		return nil, fmt.Errorf("query incident: %w", err)
	}
	return []byte(payload), nil
}

func (s *Store) ListOpenIncidents() ([][]byte, error) {
	rows, err := s.db.Query(`SELECT payload FROM incidents WHERE status = 'active'`)
	if err != nil {
		return nil, fmt.Errorf("query open incidents: %w", err)
	}
	defer rows.Close()

	var incidents [][]byte
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			return nil, fmt.Errorf("read open incident payload: %w", err)
		}
		incidents = append(incidents, []byte(payload))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate open incidents: %w", err)
	}
	return incidents, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
