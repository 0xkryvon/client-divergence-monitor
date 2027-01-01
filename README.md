# fork-sentinel

Consensus divergence monitoring for Ethereum execution and Beacon clients.
This repository now has a runnable MVP for all four planned phases.

## Project map

```text
alerts/          webhook notifications
capture/         incident records and block/log/trace/raw-tx evidence
collectors/      execution JSON-RPC and Beacon API polling
cmd/sentinel/    service and replay CLI
detectors/       head, state-root, and Beacon finality/participation signals
prometheus/      alerting rules
replay/          injected-fault and captured-incident replay
runbooks/        divergence response procedure
storage/         SQLite persistence and SQL schema
web/             TypeScript incident timeline
```

## Run the service

Copy `config.example.json` to `config.json`, then replace the local RPC URLs.
Each of the two pairs must have two clients; configure Beacon URLs for both
clients in a pair or for neither.

```sh
go run ./cmd/sentinel -config config.json
```

The service polls heads on `poll_interval` (default `2s`) and exposes:

- `/metrics`: Prometheus client health, execution heads, Beacon head/finality,
  and sustained pair disagreements.
- `/api/incidents` and `/api/incidents/{id}`: stored incident timeline data.
- `/api/incidents/{id}/artifacts/{left|right}/{block|logs|trace|raw-transactions}`:
  captured evidence.
- `/`: embedded TypeScript dashboard.

## Phase 1: collect heads

Execution heads and Beacon snapshots are polled concurrently for each client.
Every poll, including failures, is persisted in `data/sentinel.sqlite`; the
head hash and state root are also emitted as structured logs. The database
schema is in [storage/schema.sql](./storage/schema.sql). `observation_retention`
defaults to `336h` (14 days); incident evidence is retained until manually
archived or removed. Beacon finality lag is exposed as a coarse
participation-health signal; it is **not** an attestation participation
percentage.

## Phase 2: detect disagreement

Within each pair, execution block number/hash/state root and configured Beacon
slot/root/state root/finality checkpoints are compared. A mismatch must persist
for `disagreement_window` (default `12s`) before the pair is marked divergent.
Matching heads suppress pending mismatches; a failed required poll resets a
pending window. Pair availability is exposed separately from execution-client
availability.

## Phase 3: capture evidence and alert

On divergence, the service records both head snapshots and asynchronously
captures each client's full block, block logs, `debug_traceBlockByHash`
(`callTracer`), and raw signed transactions when
`eth_getRawTransactionByHash` is available. Capture failures and partial raw
transaction sets are recorded in the incident rather than reported as
successful captures. Evidence files and the SQLite database are stored under
`data/` by default. The optional `webhook_url` receives divergence and
resolution events; delivery errors are logged explicitly.

Set `webhook_url` in the local config to enable notifications. Prometheus rules
are provided in [prometheus/fork-sentinel.rules.yml](./prometheus/fork-sentinel.rules.yml).

## Phase 4: replay and fault injection

Run deterministic detector scenarios:

```sh
go run ./cmd/sentinel replay --scenario short-reorg
go run ./cmd/sentinel replay --scenario sustained-split
go run ./cmd/sentinel replay --scenario state-root-split --poll-interval 2s --window 12s
```

Each command prints whether the split was detected, its reason, and detection
time. Re-run a stored incident's detector decision with:

```sh
go run ./cmd/sentinel replay --incident data/incidents/<id>/incident.json
```

For transaction replay, point `--target-rpc` at a **loopback-only local
execution node** already at the captured parent block. The command verifies
that parent hash before submitting signed transactions, and refuses non-loopback
targets. Use `--side right` to select the other client:

```sh
go run ./cmd/sentinel replay --incident data/incidents/<id>/incident.json \
  --target-rpc http://127.0.0.1:8545 --side left
```

This replays the captured block's transactions against a local node; it does
not recreate a full consensus network or bootstrap the parent state for you.

## Dashboard build and tests

The dashboard is TypeScript with no runtime framework dependency. Build its
embedded JavaScript before building a binary:

```sh
npm --prefix web install
npm --prefix web run build
go test ./...
go test -race ./...
go vet ./...
```

Evidence capture may be partial when a client does not expose debug/raw
transaction RPC methods. Review the per-artifact status before replaying; see
the [divergence runbook](./runbooks/consensus-divergence.md).
