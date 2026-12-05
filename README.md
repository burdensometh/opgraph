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

## Recovery model

Every attempt has a stable identity and a two-phase receipt. Before touching any resource the executor persists an `intent` receipt (with an operation fingerprint and, for appends, a hash of the pre-append content); after the effect it upgrades the same receipt to `completed` with the ownership binding. The scheduler only appends `effect_applied` once the completed receipt is durable.

On resume the executor adjudicates each in-flight attempt by its stable identity and never silently replays an effect:

- **completed receipt** – the current resource is verified against the recorded digest and the effect is adopted (`effect_reconciled`) without re-execution.
- **intent receipt with a matching dangling effect** – the physical resource proves the effect already landed (exact content for writes, exact fragment at the recorded offset for appends), so it is adopted under the same attempt ID.
- **intent receipt with no effect** – the resource genuinely never changed, so the attempt is re-executed once. A terminal pre-effect failure instead closes that identity; the scheduler starts a fresh attempt and links both IDs through `step_started.replaced_attempt`.
- **damaged or conflicting effect** – a tampered resource, a foreign writer, a lost pre-append prefix or a corrupt receipt cannot be explained by the attempt. The step stops in `manual_resolution` with a `step_manual_intervention` event carrying the reason, the conflicting resource is left untouched, and independent branches keep progressing.

Each `effect_reconciled` event embeds a recovery note (outcome, reason, attempt ID and any replaced attempt), so the original attempt and its recovery result stay linked by independently inspectable evidence. A per-run generation lease fences concurrent resumers. The journal rejects broken sequence/hash chains and reports a truncated tail separately from interior corruption.

## Repository layout

- `workflow`: definition validation, topological order and immutable snapshots.
- `scheduler`: state projection, dependency decisions and run orchestration.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases and the real v1 codec.
- `api`: user-reachable HTTP protocol.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
