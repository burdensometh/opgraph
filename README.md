# OpGraph

OpGraph is a small middleware service for declarative, multi-step side effects. A workflow is a DAG of file-backed or synthetic operations. Every attempt receives a stable identity, every real resource is bound to a digest and owner, and failures compensate only the succeeded dependency closure in reverse order. Independent branches are retained. Immutable synthetic effects produce explicit semantic-compensation receipts instead of a false claim that the effect was deleted.

The service is intentionally scoped to local or isolated resources. It is suitable for deterministic demonstrations and middleware experiments; it does not contact a commercial system.

## Run

```bash
go test ./...
go run ./cmd/opgraphd -listen 127.0.0.1:8084 -data ./var
curl -sS -X POST http://127.0.0.1:8084/v1/runs -H 'content-type: application/json' --data-binary @examples/basic.json
curl -sS http://127.0.0.1:8084/v1/runs/demo-001
curl -sS http://127.0.0.1:8084/v1/runs/demo-001/artifacts
```

All file effects are resolved beneath `var/artifacts/resources`. Relative-path traversal is rejected. Durable run definitions and a hash-chained JSONL event journal live below `var/state`; attempt receipts and compensation receipts are stored separately so recovery can distinguish an effect that finished from an acknowledgement that was never appended.

## Operations

- `write_file` creates a new file and compensates by deleting it only while its digest is unchanged.
- `append_file` records the pre-append length and digest, then compensates by truncating only while no later writer has changed the post-append content.
- `synthesize` represents an irreversible aggregate output. Compensation emits an invalidation receipt while retaining the original digest for explanation.

The HTTP API supports creating, executing, resuming and inspecting runs. `GET /events`, `/artifacts`, `/pending` and `/compensations` provide independent observable evidence for each responsibility; `POST /v1/migrate` runs the reentrant legacy migration.

## Recovery model

The executor persists an attempt receipt immediately after the effect. The scheduler appends `effect_applied` afterwards. If execution stops between those boundaries, the next resume probes the same attempt identity, appends `effect_reconciled`, and never repeats the effect. A per-run generation lease fences concurrent resumers. The journal rejects broken sequence/hash chains and reports a truncated tail separately from interior corruption.

## Migrating v1 logs

Legacy v1 JSONL records (`recovery.V1Record`: `run`/`kind`/`step`/`attempt`/`unix_ms`/`payload`) have no hash chain and no ownership bindings. The reentrant migrator in `recovery/migrate.go` rebuilds them into the v2 journal without touching the old file:

- **Order and chain.** Records are read with the real v1 codec in source order and regrouped by run. Each record becomes a hashed v2 `Event` with its original timestamp; a proven `step_succeeded` claim gets an explicit, provenance-marked `effect_applied` event immediately before it so projection and compensation see the binding. Every reconstructed event carries `migrated` provenance (source line, sha256 of the exact legacy line, stable dedup key, and the raw record).
- **Proven bindings.** A claim is bound only when its run/step/attempt identity is complete, its path stays inside `artifacts/resources`, and the resource on disk digests to the claimed fingerprint (exact match, or a ≥32-hex prefix for truncated legacy digests; the stored binding is upgraded to the verified full digest and size). The binding is registered, the attempt receipt is restored, and the migrated run can be resumed by the v2 engine.
- **Pending ownership.** Claims that fail proof (missing identity/digest/resource, escape path, digest or size mismatch, binding conflict) are upserted into the pending queue (`artifacts/pending`, `GET /v1/runs/{runID}/pending`) with a reason and observed evidence. They produce no binding and no effect event; compensation planning skips steps without a binding, so an ownerless resource is never guessed, deleted or truncated. `scan_orphans` additionally queues resource files no claim or binding covers.
- **Reentrancy and mixed tails.** Committed migration entries are recognized by their stable dedup keys and must form an ordered prefix of the rebuilt plan; re-running appends only missing entries and never rewrites or duplicates the chain. Each event is fsynced individually, and a torn final line from an interrupted write is truncated before resume. A completed migration followed by native v2 events (the mixed v1/v2 tail) is left exactly as-is on re-run. Interior chain corruption or a partial migration interleaved with a native tail aborts with a typed error instead of rewriting history.

Run it as a one-shot command (the JSON report goes to stdout, diagnostics to stderr):

```bash
go run ./cmd/opgraphd -migrate-v1 ./legacy/v1 -data ./var \
  -migrate-definitions-dir ./legacy/definitions [-migrate-scan-orphans] [-migrate-strict-digest]
```

Or over HTTP:

```bash
curl -sS -X POST http://127.0.0.1:8084/v1/migrate -H 'content-type: application/json' \
  --data '{"path":"./legacy/v1/basic.jsonl","definitions":{"legacy-run-1":{...}}}'
curl -sS http://127.0.0.1:8084/v1/runs/legacy-run-1/pending
```

The Go entry points are `recovery.MigrateV1(ctx, root, path)`, `recovery.NewV1Migrator(...)`, `(*recovery.Journal).MigrateV1(...)` and `(*scheduler.Engine).MigrateLegacy(ctx, path, ...)`.

## Repository layout

- `workflow`: definition validation, topological order and immutable snapshots.
- `scheduler`: state projection, dependency decisions and run orchestration.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings, plus the pending-ownership queue for unprovable resources.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases, the real v1 codec and the reentrant v1→v2 migration.
- `api`: user-reachable HTTP protocol.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
