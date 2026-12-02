# fx-restate — implementation specification

**Package:** `@pvelleleth/fx-restate`  
**Repository:** `pvelleleth/fx-restate` (standalone public repository)  
**Target release:** 0.1.0 (experimental)  
**Status:** Proposed requirements; implementation and conformance not yet verified.

## 1. Objective

Build a TypeScript library that allows libfx's durable agent harness to use Restate as its sole durable storage and queue backend. Applications must retain the public libfx agent/session API and must not need Vercel hosting, a Vercel Workflow execution runtime, Postgres, Redis, or a separate message broker. Restate itself remains a required external service with persistent storage configured.

The library implements the World contract consumed by libfx, not the entire general-purpose Workflow SDK. Do not fork libfx, reimplement its agent loop, or implement Kollengo-specific business logic. Do not claim full World conformance unless it is independently demonstrated.

## 2. Mandatory upstream contract audit

Before implementation, pin released versions of `libfx`, `@workflow/world`, Restate server and both Restate TypeScript SDK packages. Record versions, corresponding upstream commit SHAs, licenses and the supported Node.js version in `COMPATIBILITY.md`. Inspect the actual installed package declarations and corresponding source, not only README examples. If source differs from the installed release, the installed release is authoritative.

Produce `docs/contract.md` listing every World method, capability, protocol version, data shape, return value, error, cursor rule and lifecycle operation used by the pinned libfx. Trace indirect usage in the bundled dependencies and wake handler as well. Include event creation/listing, streams, queue handler construction and delivery, version checks, run IDs, start/close, and any additional methods discovered. Identify unsupported general Workflow APIs explicitly; never return fabricated successful responses for them. Type-check the integration without broad casts or `any` used to hide incompatibilities. If the public `world()` type requires a full World, implement an explicit boundary with fail-fast unsupported methods or another upstream-supported narrow interface; document the limitation.

The upstream adapter currently supports application-supplied Worlds and capability-based fencing. Exact queue envelope, fence fields, error classes and event schemas are version-sensitive. Do not invent them from the illustrative names in this document.

## 3. Functional requirements

| ID | Requirement |
|---|---|
| FR-01 | Integrate with `createFxAgent({ durability: world(...) })` without patching libfx. |
| FR-02 | Persist accepted prompts, ordered session events, checkpoints and required metadata across application and Restate restarts. |
| FR-03 | Implement the exact event-list pagination, ordering, visibility and error semantics expected by libfx. |
| FR-04 | Provide durable queue submission, delivery, retry, acknowledgement and delayed redelivery where required by the pinned contract. |
| FR-05 | Prevent stale writers from committing fenced records; preserve libfx lease and takeover semantics. |
| FR-06 | Persist stream chunks and closure state; support ordered replay and live reads from the exact upstream cursor convention. |
| FR-07 | Preserve binary data, including images, byte-for-byte. |
| FR-08 | Isolate stores/tenants, sessions and streams; route deliveries to the correct registered agent. |
| FR-09 | Support large histories using bounded storage fragments and bounded transport responses, without silent truncation. |
| FR-10 | Provide explicit startup, shutdown and configuration validation; expose useful errors and diagnostics without leaking payloads. |

Non-goals: agent identity management, user-defined scheduling tools, email triggers, DSLs, sandboxing, authentication of end users, full Workflow SDK support, migration from Postgres World, dashboard, and frontend UI. A scheduled agent wakeup can be built by the consuming app using Restate delayed sends and a new prompt in the existing session. It is not a native libfx sleep primitive or a requirement of this adapter.

## 4. Proposed public API

```ts
import { createFxAgent } from 'libfx';
import { world } from 'libfx/durable-world';
import { createRestateWorld } from '@kollengo/fx-restate';

const backend = createRestateWorld({
  ingressUrl: process.env.RESTATE_URL!,
  namespace: 'example',
});

const agent = createFxAgent({
  name: 'example-agent',
  model: 'your-model',
  durability: world(backend, {
    name: 'restate',
    queueDurable: true,
    // Other lease/capability options must match tested behavior.
  }),
});
```

This is the desired consumer experience, not a verified signature. The implementation must also export a typed service-definition factory or equivalent registration helper and a documented way to connect queue deliveries to libfx's `wakeHandler`. Host applications own the Restate endpoint, deployment registration, agent initialization and authentication. Avoid hidden global mutable state. Namespace and service names must be stable across deployments. Credentials must be passed through supported client options, never embedded in object keys. Validate actual SDK calls against pinned declarations.

## 5. Architecture

```text
Application / libfx
    | World API
    v
fx-restate client adapter
    | Restate ingress RPC / durable send
    +--> Session Virtual Object (events, metadata, fences, outbox)
    +--> Stream Virtual Object (chunks, cursor, closure)
    +--> Delivery Service (queue worker / wake handler bridge)
              |
              +--> libfx recovery and agent execution

Restate server: persistent object state, invocation journal and durable messaging
```

Use exclusive Virtual Object handlers for short mutations and shared handlers for compatible read-only operations where supported. Never hold a session object's exclusive handler for the whole agent turn: the turn may call back into the same object to store data or receive steering. Avoid cyclic synchronous RPC dependencies. Execute libfx work in a separate delivery service or application worker. No in-memory cache, local filesystem or live connection may be necessary for correctness.

### 5.1 Session storage

Key by an unambiguous encoding of namespace/store and run ID. Use the upstream run ID format, not a replacement ID. Metadata includes schema version, sequence allocation, event indexes and any fence/lease data required by the audited contract. Store immutable event payloads in bounded pages or individual records; index them by ordered position. Store large payloads in fragments with a manifest containing length, encoding and integrity hash. Publish the event index only when all fragments are durably available. Readers must never observe half a logical event. Retried writes must return the same result where required by the contract, not allocate a second event. Distinguish operation identity from payload equality: identical payloads can represent separate legitimate events.

Use deterministic serialization with explicit binary encoding; preserve upstream IDs, timestamps, optional fields and null/undefined distinctions as required. Use Restate-supported deterministic time/ID generation inside journaled handlers. Never use arbitrary wall-clock reads or randomness in replayable logic. Persist schema version; reject unknown versions explicitly.

### 5.2 Fencing and concurrency

Read upstream fence capability and error semantics first. Implement conditional append and fence advancement in a single serialized state mutation. Reject stale writer mutations without changing logical state. Do not advertise the capability until all upstream fencing tests pass. If using libfx's renewable lease fallback, preserve its exact expiration and renewal semantics; do not equate Restate invocation ownership with a libfx lease. Queue durability and queue-provided leases are distinct; do not enable queue lease capabilities simply because Restate retries deliveries. Ensure multiple instances and delayed zombie workers cannot corrupt an event log. Test concurrent prompt submission, cancellation and steering separately from normal execution.

### 5.3 Queue transport

Use Restate durable one-way sends, with delay options when required. Construct stable delivery identities and map the actual libfx queue envelope to Restate messages. A successful queue submission must mean the invocation is durably accepted. Preserve queue name, message identity, attempt metadata, retry hints, delay and other fields actually consumed upstream. Validate delivery payloads and tenant routing before execution.

Bridge deliveries into the registered libfx wake handler using its real request/response contract (in-process Request if supported, otherwise authenticated HTTP). Acknowledge only after the upstream handler indicates success. Convert retryable errors/timeouts to Restate retry or explicit delayed redelivery according to the pinned contract; permanent malformed requests fail visibly. Ensure explicit requeues are not accidentally swallowed by deduplication of the current delivery. Do not assume a 2xx alone always means successful completion; inspect actual wake-handler behavior.

External calls from Restate handlers must use appropriate SDK durable side-effect boundaries. If executing an entire libfx turn inside `ctx.run`, treat it as an opaque retryable side effect: libfx, not Restate, checkpoints its internal steps. A crash between completion and journaling may cause redelivery. Prove that redelivery is safe. Do not call Restate context operations from inside a `ctx.run` closure. Never hold a session lock while calling libfx.

Audit the gap between storing an accepted prompt and submitting its wake job. If upstream does not already guarantee recovery across that boundary, implement a compatible durable outbox/reconciliation strategy or document a blocking upstream limitation. Do not invent wake jobs from ambiguous event types. Prefer an atomic state update plus journaled durable send where the contract permits. Test crash after event append and before enqueue, as well as accepted enqueue with lost response. Restate idempotency retention is finite; do not rely on it as permanent deduplication.

### 5.4 Streams

Use a separate Virtual Object keyed by namespace, run ID and stream identity. Maintain monotonically ordered chunk positions, a committed high-water mark and terminal/closure metadata. Implement actual `write`, batch-write, read, metadata and close operations found in the audit; do not assume their signatures. Preserve batch order even under concurrent writers and retries. Make closure idempotent and enforce upstream write-after-close semantics.

The client adapter implements the required JavaScript `ReadableStream` using cursor-based reads from persistent chunks. Use bounded pages, backpressure, cancellation and adaptive polling (initial suggestion: 100–250 ms while active, backing off to 1–2 s while idle). Poll outside Restate handlers; do not maintain a long exclusive invocation waiting for chunks. Emit only committed chunks in order; do not signal EOF merely because a page is empty. Close only after the terminal marker is observed and all requested chunks are emitted. Handle reconnect/replay, binary chunks, abort and transport retries. If upstream requires an atomic batch, stage fragments and publish together. No external pub/sub is required for the initial design; polling latency and cost must be benchmarked.

### 5.5 Large payloads and state

Restate imposes per-message/state-entry limits, and Cloud quotas may differ from self-hosted settings. Do not assume any particular advertised limit is universal. Begin with a configurable fragment size of 256 KiB and a conservative 1 MiB RPC page budget, including serialization overhead. Measure actual encoded size. Use lazy state access on supported server versions; never enumerate or eagerly fetch the full session on each append.

A logical event or checkpoint can be larger than one transport message. Chunk both storage AND RPC requests/responses. For reads, reconstruct complete upstream objects in the application adapter outside Restate; for writes, stage bounded fragments and finalize via manifest. Handle retries of incomplete uploads and garbage-collect orphaned fragments only under a safe, explicit policy. Preserve exact event semantics when listing pages containing large events. Avoid an unbounded array of event IDs in one metadata key; use indexed pages/ranges. Never silently drop history or checkpoints. Document memory cost when libfx itself needs a complete checkpoint. If unavoidable upstream operations cannot be represented within supported limits, fail the feasibility gate before promising a release.

## 6. Security and operations

- Namespace/store isolation is mandatory; use collision-free composite keys and reject invalid identifiers. Namespace separation alone is not end-user authorization.
- Keep Restate ingress and worker endpoints authenticated/private. Verify queue routing and never expose a generic wake endpoint publicly without validation.
- Do not log prompts, credentials, image bytes or tool results. Log IDs, timings, status and error categories. Document Restate persistence, backup and access-control assumptions.
- Expose lightweight metrics for delivery attempts, queue age, append latency, stream lag, poll counts and payload bytes. Avoid high-cardinality user identifiers by default.
- No automatic destructive retention in v0.1. Document storage growth, deletion behavior supported by the contract and operator responsibilities. Shutdown must stop local polling without deleting durable state or acknowledging unfinished work.

## 7. Repository and packaging

```text
fx-restate/
  src/
    index.ts
    world.ts
    config.ts
    codec.ts
    events.ts
    streams.ts
    queue.ts
    services/session.ts
    services/stream.ts
    services/delivery.ts
  tests/unit/
  tests/integration/
  tests/conformance/
  examples/basic-agent/
  docs/contract.md
  docs/architecture.md
  COMPATIBILITY.md
  README.md
  LICENSE
  package.json
  tsconfig.json
  docker-compose.yml
  .github/workflows/ci.yml
  .github/workflows/publish.yml
```

Use strict TypeScript, ESM, generated declarations, explicit package exports and a locked dependency graph. Suggested Node.js baseline: 22+, subject to upstream support. Keep `libfx` and World types as compatible peer/dev dependencies where appropriate; SDK packages as runtime dependencies if imported at runtime. Use Apache-2.0 as proposed license, verify all dependency and copied-test licenses, retain required notices and attribution. Do not bundle upstream native binaries unnecessarily. Provide npm tarball smoke test in a clean consumer project. GitHub Actions must run typecheck, lint, unit tests, integration tests and package build. Publish public scoped package via npm trusted publishing/OIDC where supported, with release approval; do not actually publish or create remote resources without maintainer authorization.

## 8. Acceptance tests

Use a deterministic/scripted model and tool harness; mandatory CI must not depend on paid model credentials. Run against a real Restate server with persistent volumes, not only mocks. Prefer upstream durability test fixtures/drivers when legally and technically reusable; otherwise port equivalent cases with attribution. Add real libfx integration smoke tests using the pinned release.

| ID | Scenario | Pass condition |
|---|---|---|
| T01 | Prompt accepted, process restarted | Stored prompt remains accessible and executes. |
| T02 | Kill worker mid-model call | Recovery follows libfx checkpoint semantics; no missing completed records. |
| T03 | Kill after tool side effect but before result persisted | Upstream idempotent/non-idempotent policy preserved; stable execution IDs where promised. |
| T04 | Duplicate queue delivery / lost acknowledgement | No duplicate logical completion or corruption. |
| T05 | Kill between prompt persistence and queue send | Accepted work eventually runs or explicit recoverable failure is surfaced; no silent stranding. |
| T06 | Stale writer after takeover | Old fence rejected; current writer unaffected. |
| T07 | Concurrent prompts, steering, cancel | Correct upstream ordering and control semantics; no deadlocks. |
| T08 | Reconnect stream at arbitrary cursor | Byte-identical ordered replay, no gaps or duplicates per logical position. |
| T09 | Batch stream write interrupted / close race | Upstream visibility and terminal semantics preserved. |
| T10 | Stream cancellation and network error | Reader exits or retries appropriately; durable chunks remain. |
| T11 | Binary image round-trip | Exact byte equality. |
| T12 | 100 MiB aggregate history | Bounded RPCs and successful ordered pagination. |
| T13 | Single checkpoint larger than configured RPC limit | Lossless fragmentation/reassembly; no partial event visibility. |
| T14 | Restart Restate with same volume | Events, chunks and pending deliveries survive. |
| T15 | Delayed delivery across restart | Not delivered early; eventual delivery after delay. |
| T16 | Separate stores with overlapping logical IDs | No cross-store reads, writes or execution. |
| T17 | Unsupported APIs/version/invalid payload | Explicit typed failure; no false success. |
| T18 | Crash after fragments staged before commit | No partial event exposed; retry can complete. |
| T19 | Two independent sessions execute simultaneously | No global serialization or cross-session interference. |
| T20 | npm pack + install in clean project | Public imports and real libfx integration work. |

Test faults at controlled boundaries, not merely random process kills. Include a watchdog for deadlocks. Compare results against a supported reference World for the same scripted workloads. Do not claim exactly-once external tool side effects: they require tool-level idempotency and libfx's policy.

## 9. Performance and release gates

Record append and queue latency p50/p95, time-to-first-stream-chunk, reconnect catch-up throughput, invocation counts, bytes written/read, process memory and Restate disk growth. Test small and large sessions, 1/10/50 concurrent sessions and multiple readers. Suggested initial target for local testing: p95 stream delivery lag under 500 ms for an active reader, with no unbounded memory growth; this is a proposed benchmark target, not a guaranteed SLA. Compare against Postgres World if practical; it is a benchmark dependency only, never a runtime dependency.

Gate A — Contract feasibility: audit complete; real libfx prompt, queue and stream prototype works; oversized logical event round-trip works; identify all unsupported interfaces. If a blocker exists, report it before expanding implementation.

Gate B — Correctness: all mandatory acceptance tests pass against real Restate, including crash windows and fencing; no known data loss or tenant leakage.

Gate C — Distribution: reproducible build, documented compatible versions, clean npm tarball install, self-hosted quickstart, explicit limitations and license notices. Verify Cloud deployment before advertising Cloud support. Keep experimental status until evidence supports a stronger claim.

## 10. Implementation order and handoff

1. Pin versions and write contract audit; validate service registration and wake bridge.
2. Implement codec, bounded fragmentation and event storage with ordering/fencing.
3. Implement queue delivery, retry mapping and crash-window recovery.
4. Implement stream storage and client readable stream.
5. Integrate real libfx; add deterministic conformance and fault-injection tests.
6. Benchmark, document operational limits, package and prepare release.

The coding agent must deliver working source, tests, runnable example, docs, and a final report listing verified versions, commands executed, test results, unresolved defects and any deviations. Do not mark a milestone complete using mocks alone. Prefer the smallest correct design; avoid unrelated platform features.

## 11. Upstream references

- [libfx SDK README](https://github.com/vercel-labs/fx/blob/main/sdk/README.md)
- [libfx World adapter](https://github.com/vercel-labs/fx/blob/main/sdk/durable/world.mjs)
- [libfx durable implementation](https://github.com/vercel-labs/fx/blob/main/sdk/durable.js)
- [fx SDK contributor and test instructions](https://github.com/vercel-labs/fx/blob/main/sdk/AGENTS.md)
- [Workflow World interface](https://github.com/vercel/workflow/blob/main/packages/world/src/interfaces.ts)
- [Restate TypeScript ObjectContext](https://restatedev.github.io/sdk-typescript/interfaces/_restatedev_restate-sdk.ObjectContext.html)
- [Restate delayed send options](https://restatedev.github.io/sdk-typescript/types/_restatedev_restate-sdk.ClientSendOptions.html)
- [Restate reference agent](https://github.com/restatedev/agent)
- [Restate examples](https://github.com/restatedev/examples)

These references point at moving upstream documentation. Replace or supplement them with commit-pinned links during the contract audit. Architectural feasibility is supported by available interfaces, but full conformance, queue crash-window behavior, performance and Cloud quotas remain unverified until implementation tests pass.
