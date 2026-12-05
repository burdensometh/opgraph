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

The executor persists an attempt receipt immediately after the effect. The scheduler appends `effect_applied` afterwards. If execution stops between those boundaries, the next resume probes the same attempt identity, appends `effect_reconciled`, and never repeats the effect. A per-run generation lease fences concurrent resumers. The journal rejects broken sequence/hash chains and reports a truncated tail separately from interior corruption.

## Definition revisions and in-flight migration

Publishing a workflow definition creates a new, immutable revision; existing runs keep interpreting their historical events under the contract that was active when those events were emitted. Moving an in-flight run to a newer revision requires an **explicit revision map** (`revision_map.steps`, old step id -> new step id). Steps absent from the map keep their identity automatically.

- **Compatible renames continue.** When only step ids change, the map translates historical events through an alias chain while projecting onto the current graph. The hash-chained journal, attempt receipts and artifact bindings are never rewritten; they keep the original step id, and compensation still follows the original binding.
- **Incompatible contract changes are rejected before any new effect.** A step that already emitted events may not change its operation, commit boundary or dependency edges (renames of upstream dependencies are translated, so pure renames stay compatible). Pending steps may change freely, including being removed. All incompatibilities are returned together as a typed `IncompatibleRevision` error.
- **New runs use the new revision; old snapshots stay traceable.** The run's baseline `definition.json` is immutable; every migrated revision is stored as `definition.vN.json` and exposed through `GET /v1/runs/{id}/definitions`. Revisions are also published to the global definition registry.
- **Interrupted migrations are safe to resume.** The durable snapshot is written before the `definition_migrated` event. A crash in between leaves an orphan snapshot; retrying the migration appends the event at most once, never repeats the rewrite, and never rebinds an artifact.

Migration endpoints:

```bash
curl -sS -X POST http://127.0.0.1:8084/v1/definitions -H 'content-type: application/json' \
  --data-binary @examples/revision-v2.json
curl -sS -X POST http://127.0.0.1:8084/v1/runs/demo-001/migrations -H 'content-type: application/json' \
  --data-binary @examples/migrate.json
```

## Repository layout

- `workflow`: definition validation, topological order, immutable snapshots and revision compatibility.
- `scheduler`: state projection (with alias translation), dependency decisions, run orchestration and migrations.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases, the real v1 codec and the definition registry.
- `api`: user-reachable HTTP protocol.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
