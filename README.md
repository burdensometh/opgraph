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

### Fencing generations

Every lease acquisition returns a monotonically increasing **fence generation**; the number is a durable high-water mark that survives an orderly release (the lease is marked released rather than deleted, so a counter can never reset). A background renewer extends the current generation while the holder is alive. When a lease expires, the next resumer takes a strictly higher generation.

- Only the validated current generation may dispatch attempts, append events or write terminal run states. The dispatch loop re-checks the fence before every step, every compensation and every terminal event.
- `Renew` and `Release` are compare-and-swap on the exact `(owner, generation)`: an old holder cannot extend or remove a newer lease. A failed renewal surfaces as a fence error and the superseded holder stops without writing further state.
- Every journal event after `run_created` carries its `generation` and `lease_owner` inside the hash-chained record. Appends validate against the live lease and reject regressing generations; `VerifyFences` audits the durable trail offline.
- External effects are gated too: the attempt executor validates the fence on open, before touching the resource and before acknowledging the effect, and stamps both the attempt receipt and artifact binding with the authorizing generation. Compensation receipts carry the same provenance. A superseded holder is therefore unable to produce or reconcile any effect under its stale generation.

## Repository layout

- `workflow`: definition validation, topological order and immutable snapshots.
- `scheduler`: state projection, dependency decisions and run orchestration.
- `attempts`: operation adapters, stable attempt receipts and fault hooks.
- `artifacts`: path containment, digests and ownership bindings.
- `compensation`: reverse planning and physical or semantic compensation.
- `recovery`: hash-chained event journal, leases and the real v1 codec.
- `api`: user-reachable HTTP protocol.

The `examples` directory contains a normal request. Author-only failure plans, legacy samples and task probes are deliberately kept outside this production tree.
