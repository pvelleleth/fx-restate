# fx-restate

A Restate-backed World for libfx 0.0.18. Restate stores each session’s fenced event log, UI output, and binary image streams. Committing an input also submits its wake. The adapter is experimental.

For a first self-hosted turn, follow the [local deployment and operations guide](docs/operations.md). For release evidence, see the [acceptance checks](docs/acceptance.md), [metrics](docs/metrics.md), [benchmark results](docs/benchmarks.md), and [experimental release procedure](docs/release.md).

## Run the checks

Use Node.js 22.12 or later. Integration tests require a local Docker engine and CLI and use the Restate 1.7.9 image.

```sh
npm ci
npm run lint
npm run typecheck
npm test
npm run test:integration
npm run test:scale
npm run test:pack
node examples/wake.mjs
```

The example passes a request through a real libfx agent's wake handler. Its empty storage fixture returns a missing run, so the agent prints “unknown message” and acknowledges the wake without calling a model. The sender-crash test uses a real Restate server with always-replay enabled. It kills a libfx sender after its prompt append, waits for a second worker to finish the turn against a local scripted model, and checks the durable log and invocation ID. The worker loads the original PNG from Restate and a fresh reader replays its UI output. The suite also covers competing writers, delayed redelivery, interrupted uploads, batch publication, and stream closure.

The server-restart test kills the Restate process with SIGKILL, removes the container, and starts a replacement with the same named volume and node name. The worker stays up. Fresh clients compare the session log, resume an open UI stream, and read a closed PNG stream. The test attaches to the original pending and delayed invocation IDs and checks the delivery deadline. It removes its isolated volume and containers during teardown. Run this case on its own with the following command.

```sh
npm run build && node --test tests/integration/restart.test.mjs
```

The [worker-crash tests](tests/integration/worker-crash.test.mjs) kill the process serving libfx and the Restate delivery handler. A replacement binds the same endpoint and receives the original wake. The tests interrupt a streaming model request after a tool result commits and interrupt each tool mode after an external counter increments but before its receipt returns. To run these cases separately, use the following command.

```sh
npm run build && node --test tests/integration/worker-crash.test.mjs
```

The concurrency tests submit two prompts and a steer while a session is streaming, then cancel the active turn. They check fencing and compare the order of completed turns with the committed prompt order. A separate case holds one session’s model response open until a second session finishes. Both use a local scripted model and run without an fx or Codex login.

```sh
npm run build && node --test tests/integration/concurrency.test.mjs
```

## Host wiring

Give each store three stable service names. Register the session object, stream object and delivery service together, and use the same store string in libfx.

```ts
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import * as restate from "@restatedev/restate-sdk";
import { createRestateWorld, createSessionService, createStreamService, createDeliveryService } from "@pvelleleth/fx-restate";

const config = { store: "example", sessionName: "ExampleSessions", streamName: "ExampleStreams", deliveryName: "ExampleDelivery" };
const backend = createRestateWorld({ url: ingressUrl }, config);
const agent = createFxAgent({
  name: "helper",
  durability: world(backend, { name: "restate", store: config.store, queueDurable: true }),
});
const sessions = createSessionService(config.sessionName, config.store, config.deliveryName);
const streams = createStreamService(config.streamName, config.store);
const delivery = createDeliveryService(config.deliveryName, config.store, agent.wakeHandler());
restate.serve({ services: [sessions, streams, delivery] });
```

Use libfx's default renewable leases with this configuration. Queue-provided leases and inline request execution assume a delayed backstop, while the event store schedules the wake immediately on commit. Keep ingress and worker endpoints private. SDK connection options support authentication headers.

The client stages immutable fragments (256 KiB by default), then commits a manifest. Its optional `fragmentBytes` setting accepts sizes from 1 through 262144 bytes. Finalization verifies the event digest and validates the log entry. Memory during finalization and client reconstruction scales with one logical event, and the client holds the requested list page in memory. Incomplete uploads consume storage until an operator implements a safe retention policy.

## Reading and closing streams

`streams.get(runId, name, startIndex)` returns a live byte stream. Index zero starts at the first logical chunk. A negative index counts back from the committed length at open. Readers wait at the tail of an open stream and can cancel independently. For a snapshot, use `streams.getChunks(runId, name, { limit, cursor })` and pass its returned cursor to the next call. A fragmented image occupies one index and returns as one byte array.

`streams.writeMulti` publishes the whole batch at consecutive indexes. Within one World, calls on a stream follow submission order. Across Worlds, batch commits and stream closure serialize on the stream object. A batch that loses to closure receives HTTP 409. Closing twice is safe. Closing a World stops local readers and drains its submitted stream writes. The host that passes a World instance to libfx owns its shutdown.

See [the contract audit](docs/contract.md) and [version pins](COMPATIBILITY.md).
