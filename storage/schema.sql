PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS head_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pair TEXT NOT NULL,
    client TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    up INTEGER NOT NULL,
    error TEXT NOT NULL DEFAULT '',
    block_number INTEGER NOT NULL DEFAULT 0,
    block_hash TEXT NOT NULL DEFAULT '',
    parent_hash TEXT NOT NULL DEFAULT '',
    state_root TEXT NOT NULL DEFAULT '',
    beacon_up INTEGER NOT NULL DEFAULT 0,
    beacon_error TEXT NOT NULL DEFAULT '',
    beacon_slot INTEGER NOT NULL DEFAULT 0,
    beacon_root TEXT NOT NULL DEFAULT '',
    beacon_state_root TEXT NOT NULL DEFAULT '',
    finalized_epoch INTEGER NOT NULL DEFAULT 0,
    current_justified_epoch INTEGER NOT NULL DEFAULT 0,
    finality_lag_epochs INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS head_observations_pair_time
    ON head_observations(pair, observed_at);
CREATE INDEX IF NOT EXISTS head_observations_time
    ON head_observations(observed_at);

CREATE TABLE IF NOT EXISTS incidents (
    id TEXT PRIMARY KEY,
    pair TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    started_at TEXT NOT NULL,
    resolved_at TEXT NOT NULL DEFAULT '',
    payload TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS incidents_started_at
    ON incidents(started_at DESC);

CREATE TABLE IF NOT EXISTS incident_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id TEXT NOT NULL REFERENCES incidents(id),
    event_type TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    payload TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS incident_events_incident_time
    ON incident_events(incident_id, occurred_at);
