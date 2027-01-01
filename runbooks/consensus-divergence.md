# Consensus divergence response

1. Confirm `/metrics` reports `sentinel_pair_disagreement{pair="…"} 1` and
   that both execution clients are up. Check Beacon API health too when
   `beacon_url` is configured for the pair.
2. Open the incident in the dashboard. Compare block number, hash, state root,
   Beacon head roots, and finalized/justified epochs. A `block_number`
   mismatch can be a lag; the detector suppresses mismatches shorter than its
   configured window.
3. Preserve the incident directory and SQLite database. The incident record
   lists each evidence artifact and capture errors. A missing trace can mean
   that the client does not expose `debug_traceBlockByHash`; do not interpret
   that as a successful empty trace.
4. Run `go run ./cmd/sentinel replay --incident data/incidents/<id>/incident.json`
   to reproduce the detector decision and measured delay. Use the injected
   scenarios to verify behavior after detector/configuration changes.
   For transaction replay, point `--target-rpc` at a loopback execution node
   already at the captured parent block; the CLI verifies the parent hash before
   submitting any signed transaction.
5. Compare the captured blocks and logs with the clients' own logs and the
   chain's finalized checkpoint. Escalate to the client/on-call owners with the
   incident ID and both block hashes; avoid restarting or rewinding clients
   until evidence has been retained.
6. After heads converge, confirm the incident is marked resolved and record
   follow-up actions in the normal incident-management system.
