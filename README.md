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

The HTTP API supports creating, executing, resuming, cloning and inspecting runs, plus confirming a parked manual resolution. `GET /events`, `/artifacts` and `/compensations` provide independent observable evidence for each responsibility.

## Multi-tenancy

One engine serves many tenants. Every run, relative path, artifact binding (the digest/size summary), attempt receipt, compensation receipt, journal/lease and request identity is scoped by a tenant boundary. Two tenants may use the same run id or the same relative path and still never read or affect each other:

- Tenant identity is supplied per request via the `X-Tenant-ID` header (also accepted as `X-Tenant-Id`/`X-Tenant`/`X-Tenant-Key`/`Tenant-Id`), a `tenant_id` (or `tenant`) field in the JSON body, a `tenant_id`/`tenant` query parameter, or the `/v1/tenants/{tenant}/runs/...` path prefix. Requests with no tenant marker use the built-in `default` tenant, which keeps the original on-disk layout and the historical Go/HTTP call surface.
- Named tenants get independent sub-trees: `state/tenants/<tenant>/runs/<run>/` (hash-chained journal + lease), `artifacts/resources/tenants/<tenant>/<relative-path>` (physical files), `artifacts/bindings/tenants/<tenant>/<run>/<attempt>.json`, `attempts/attempt-receipts/tenants/<tenant>/<run>/...` and `compensation/compensation-receipts/tenants/<tenant>/<run>/...`. The logical path namespace is therefore per tenant even when the relative path string is identical.
- Physical bytes may be deduplicated internally without changing this contract; ownership records and compensation authority are never merged. Every persisted record carries `tenant_id`, and every read/list is filtered by the caller's tenant.
- Recovery (`/resume`), clone (`POST /v1/runs/{runID}/clone`) and manual confirmation (`POST /v1/runs/{runID}/manual-confirm`, also aliased at `/manual_confirm`, `/manual/confirm` and `/confirm`) all re-resolve the run, journal, lease and referenced receipt inside the caller's tenant before any effect. A cross-tenant reference is rejected with `404` for an out-of-scope run (existence is not disclosed) or `403` (`model.ErrCrossTenant`) for a mismatched attempt/binding reference, and no journal append, lease write, state transition or filesystem mutation occurs first.
- Clone copies only the immutable definition snapshot of the source run in the **same** tenant into a fresh run id; it does not copy bindings or compensation receipts, so the clone owns its effects and compensation authority. `{"new_run_id":"...","execute":true}` may create and run the clone immediately.
- Manual confirmation closes a step parked as `manual_resolution` (for example because a bound resource changed after the attempt). The owner re-validates the tenant and the exact `step_id`/`attempt_id`; the `manual_confirmed` event transitions the step to `compensated` and the run to `compensated` once no manual step remains. Confirmation is an acknowledgement, not a forced overwrite/delete, so reviewed content is preserved.

```bash
curl -sS -X POST http://127.0.0.1:8084/v1/runs \
  -H 'content-type: application/json' -H 'X-Tenant-ID: acme' \
  --data-binary @examples/basic.json
curl -sS http://127.0.0.1:8084/v1/runs/demo-001/artifacts -H 'X-Tenant-ID: acme'
curl -sS -X POST http://127.0.0.1:8084/v1/runs/demo-001/clone \
  -H 'content-type: application/json' -H 'X-Tenant-ID: acme' \
  --data '{"new_run_id":"demo-001-copy"}'
```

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
