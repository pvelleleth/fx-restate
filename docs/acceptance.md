# Self-hosted acceptance checks

The IDs below refer to [the specification](../fx-restate-spec.md#8-acceptance-tests). The ordinary test commands use scripted model responses, not paid credentials. CI runs the integration, scale and package checks separately so a small smoke test cannot substitute for the larger workloads.

| Scenarios | Reproducible check |
|---|---|
| T01, T05: accepted input survives sender loss; T06: stale writers; T11: exact image bytes; T13, T18: fragmented and interrupted event publication | `tests/integration/events.test.mjs` |
| T02, T03: worker lost during a model request or a writing tool | `tests/integration/worker-crash.test.mjs` |
| T04: duplicate send and lost acknowledgement after a completed turn; compare the same prompt on the bundled libfx Local World | `tests/integration/delivery.test.mjs`, `tests/integration/lost-ack.test.mjs`, `tests/integration/enqueue-response.test.mjs` (lost producer response) |
| T07, T19: steer/cancel during concurrent prompts; independent sessions make progress | `tests/integration/concurrency.test.mjs` |
| T08, T09, T10, T11: stream replay, atomic batch/close, cancellation, dropped network response, and binary data | `tests/integration/streams.test.mjs`, `tests/integration/stream-network.test.mjs` |
| T12: 100 MiB aggregate ordered history and bounded wire messages | `npm run test:scale` |
| T14, T15: persistent-volume restart with pending and scheduled wakes | `tests/integration/restart.test.mjs` |
| T16, T17: two valid stores with overlapping IDs; malformed or unsupported requests | `tests/integration/isolation-validation.test.mjs` |
| T20: install the tarball outside the source tree, import its public API, finish a real libfx turn | `npm run test:pack` |

On the local Node 24.13.0 / disk-backed Restate 1.7.9 run, T12 compared 104,857,600 input bytes across 401 events and 58 pages. The largest observed ingress request body was 349,664 bytes and the largest response body 349,530 bytes, both below the 1 MiB test budget. Peak RSS was 202,656 KiB for the combined client/proxy/worker process and 879,528 KiB for Restate. These are one-run observations, not a memory bound.

Run all integration files with `npm run test:integration`. To isolate a fault boundary, run `npm run build` and then `node --test <file>`. The lost-ack reference comparison covers one scripted turn; it is not a claim of complete parity with every World. A passing worker-loss test does not make external side effects exactly-once. See [the contract](contract.md#worker-loss-during-a-turn) for the idempotency behavior and [benchmarks](benchmarks.md) for performance limits.
