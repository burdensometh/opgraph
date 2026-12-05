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

The HTTP API supports creating, executing, resuming and inspecting runs. `GET /events`, `/artifacts` and `/compensations` provide independent observable evidence for each responsibility. `GET /v1/runs/{runID}/receipt` (alias `/settlement`) returns the final settlement receipt, which classifies every node as `retained` (independent successful branches whose artifacts and completion status are untouched), `skipped` (successors blocked by a failed dependency), `compensated` (failed-chain ancestors rolled back in reverse dependency order), plus separate `failed` and `manual_resolution` buckets and the authoritative `compensation_order`.

## Recovery model

The executor persists an attempt receipt immediately after the effect. The scheduler appends `effect_applied` afterwards. If execution stops between those boundaries, the next resume probes the same attempt identity, appends `effect_reconciled`, and never repeats the effect. A per-run generation lease fences concurrent resumers. The journal rejects broken sequence/hash chains and reports a truncated tail separately from interior corruption.

## Failure settlement and repeated recovery

When a step fails, compensation is scoped to the transitive dependency closure of that failed chain: `compensation.Plan` selects only bound ancestors of the failed step (and the failed step itself when it bound a resource), ordered by reverse topological order of `depends_on`. Branches with no dependency path into the failed chain are never planned: their files stay on disk and their steps remain `succeeded`. Successors of the failed node (and of any compensated ancestor whose effect disappeared) are projected `skipped` exactly once.

Compensation is idempotent at three fences: a step already projected `compensated`/`manual_resolution` is skipped by the planner; a durable compensation receipt under `compensation/compensation-receipts` means the redemption already happened, so recovery only re-appends the missing `compensation_completed` acknowledgement; and `compensation.Manager.Apply` deduplicates by `(run_id, attempt_id)` and returns the stored receipt without performing the physical or semantic effect again. A resume that finds a step in `compensating` state finishes the interrupted reverse-order plan. The failure anchor stays `failed` (it is never rewritten to `skipped` on a later resume), and an already-settled run appends no duplicate `run_compensated` marker. The derived `model.RunReceipt` (also embedded as `receipt` in every `RunState` projection) is rebuilt from the journal and compensation receipts on every read, so repeated recovery leaves the retained/skipped/compensated classification stable.

## Repository layout

- `workflow`: definition validation, topological order and immutable snapshots.
- `scheduler`: state projection, dependency decisions, run orchestration, idempotent compensation reconciliation and the final retained/skipped/compensated receipt.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases and the real v1 codec.
- `api`: user-reachable HTTP protocol.
- `specprobe`: black-box contract tests for the parallel-branch failure, reverse-order compensation and repeated-recovery receipt.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
