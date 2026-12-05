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

The HTTP API supports creating, executing, resuming and inspecting runs. `GET /events`, `/artifacts`, `/compensations`, `/outputs` and `/inputs` provide independent observable evidence for each responsibility.

## Typed outputs and input interpolation

A step may declare named, typed outputs taken from intrinsic result fields:

- `value_from: path` / `content` yield `string`; `digest` yields `digest` (file ops); `size` yields `integer` (file ops).
- Downstream operations interpolate `${step.output}` inside `path`, `content` and `inputs`.

Reference binding is pinned to a concrete upstream revision. Every successful attempt publishes an immutable, revision-numbered record (`output_published`, revision number equals the attempt ordinal). When an upstream retries and publishes revision 2, downstream attempts that have not started resolve against revision 2; an attempt already past `inputs_bound` keeps the snapshot it actually read, and reconciliation after a crash reuses that frozen snapshot instead of re-resolving. Each attempt's snapshot records, per reference, the run, step, output, attempt id, revision, type and a type-tagged value digest.

Failures are rejected before any effect:

- a missing or not-yet-published output is `ErrMissingOutput`;
- a produced value that does not match the declared type is `ErrTypeMismatch`;
- a run-qualified reference such as `${other-run.step.output}` is `ErrCrossRunReference`, rejected at definition time;
- malformed interpolation and references to non-dependency steps or undeclared outputs are rejected when the run is created.

`max_attempts` (default 1) bounds retries. Pre-effect failures and binding failures consume an attempt without touching a resource; after-effect ambiguity is always reconciled under the original attempt identity. `GET /outputs` lists every revision (including superseded ones) and `GET /inputs` lists every attempt's frozen snapshot, so recovery can explain which input version each attempt actually read.

## Recovery model

The executor persists an attempt receipt immediately after the effect. The scheduler appends `effect_applied` afterwards. If execution stops between those boundaries, the next resume probes the same attempt identity, appends `effect_reconciled`, and never repeats the effect. A per-run generation lease fences concurrent resumers. The journal rejects broken sequence/hash chains and reports a truncated tail separately from interior corruption.

## Repository layout

- `workflow`: definition validation, topological order and immutable snapshots.
- `outputs`: typed output declarations, revision records, interpolation and type-tagged value digests.
- `scheduler`: state projection, dependency decisions, input binding/freeze and run orchestration.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases and the real v1 codec.
- `api`: user-reachable HTTP protocol.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
