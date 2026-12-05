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

The HTTP API supports creating, executing, resuming and inspecting runs. `GET /events`, `/artifacts` and `/compensations` provide independent observable evidence for each responsibility.

## Commit boundaries

A step may declare `"commit_boundary": true`. Such a step is a durable commit point for its transitive dependency closure (the boundary step plus every step it depends on). The boundary protocol is:

1. The step's effect is executed and its attempt receipt is persisted; the executor's binding is registered and the journal records `effect_applied` (or `effect_reconciled` after an ambiguous crash) followed by `step_succeeded`, each fsynced.
2. The engine verifies from the journal projection that the boundary step and **every predecessor** are persisted as succeeded.
3. Only then does the journal append a `boundary_committed` marker carrying the covered step ids, attempt ids and artifact digests. That append is the commit point: the boundary is effective only after the predecessor nodes **and** the log are both durable.

When a later step fails, compensation plans the failed step's ancestor closure minus the closures of all durable boundaries. Compensation therefore covers only the current uncommitted segment; resources confirmed before a boundary are never auto-deleted or truncated, and their bindings, attempt receipts and marker evidence remain available for cross-boundary dependencies. Independent branches are still outside the ancestor closure and remain intact.

Recovery near a boundary distinguishes the windows correctly:

- marker durable → the prefix is committed and excluded from compensation;
- `step_succeeded` durable but the marker missing (stop between the two records) → the resume sweep re-runs the commit protocol and appends the marker;
- marker append torn (partial final JSON line) → the journal repairs the truncated tail at the last valid record boundary, so the fragment is never replayed as a commit and never merges with the next append; the boundary is then committed through the same gate.

A half-committed segment is thus never misread as committed (the marker is the only commit evidence) and never triggers a full rollback (effects are reconciled through the stable attempt identity instead of being repeated or compensated away).

## Recovery model

The executor persists an attempt receipt immediately after the effect. The scheduler appends `effect_applied` afterwards. If execution stops between those boundaries, the next resume probes the same attempt identity, appends `effect_reconciled`, and never repeats the effect. A per-run generation lease fences concurrent resumers. The journal rejects broken sequence/hash chains and reports a truncated tail separately from interior corruption.

## Repository layout

- `workflow`: definition validation, topological order and immutable snapshots.
- `scheduler`: state projection, dependency decisions and run orchestration.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases and the real v1 codec.
- `api`: user-reachable HTTP protocol.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
