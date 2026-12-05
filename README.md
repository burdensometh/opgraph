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

## Nested subgraphs

A step with operation kind `subgraph` invokes another workflow as a node of the parent graph. The child run is an independent run: it gets a deterministic identity (`<parent>/sub/<step>`, extended for deeper levels), its own hash-chained journal, lease, attempt receipts and artifact bindings. The parent never holds a child binding; it only keeps artifact references produced by declared exports.

- **Independent identity and takeover.** A resumed parent re-enters the existing child run. Because the id is derived from the parent run and step id, a second child run is never created. Resuming a completed hierarchy is a no-op.
- **State reduction.** When the child completes, the parent records a `subgraph_reduced` event carrying `ArtifactReference` values for each declared export. Downstream parent steps consume them through `ref:<step>.<export>` inputs, which resolve to durable `artifact://<child-run>/<attempt>#<digest>` locators after verifying the child binding still exists.
- **Declared failure handling.** `failure_policy` decides which run owns cleanup and the two sides never both clean:
  - `compensate_internal` (default): the child compensates its own effects; the parent observes the reduced failure and has no child receipts.
  - `escalate`: the child stops at the first failure and keeps its bindings; the parent physically compensates them once, recording receipts under the child run identity.
- **Validation before execution.** Nested recursion (a definition re-entering an ancestor graph), cross-layer dependencies (a step depending on a step inside another graph), undeclared or unowned export references and unknown failure policies are all rejected at build time. Sibling subgraphs may share a definition.

`GET /v1/runs/{runID}/subgraphs` lists the child runs a run spawned or took over. See `examples/nested.json`.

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
