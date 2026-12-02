# Adapter metrics

Metrics are off by default. Pass a `MetricsSink` to the World (or `createEventStore` for event-only clients) and separately to the delivery worker. There is no collector, network exporter, retained sample history, or required telemetry dependency.

```js
const totals = new Map();
const metrics = ({ name, value }) => {
  if (name === "delivery_attempts" || name === "stream_polls") {
    totals.set(name, (totals.get(name) ?? 0) + value);
  }
  // Record the other names in histograms in your own telemetry backend.
};
const backend = createRestateWorld(connection, { ...config, metrics });
const delivery = createDeliveryService(config.deliveryName, config.store, wake, { metrics });
```

| Sample name | Meaning |
| --- | --- |
| `delivery_attempts` | Counter increment of 1 before each actual wake call, including failures and redeliveries. Replaying a completed Restate journal step does not invoke the sink again. |
| `queue_age_ms` | Wall-clock milliseconds from submission (or atomic input append) to each wake attempt, including scheduled delay and retries. Absent for messages from older producers. The enqueue timestamp is producer-reported, not trusted evidence of submission time. Keep producer and worker clocks synchronized; negative ages are clamped to zero. |
| `append_latency_ms` | Client elapsed milliseconds for a successful `events.create`, from encoding through staging, append and materialization. Includes successful idempotent calls, not failed or fenced writes. |
| `event_payload_bytes` | Byte length of the canonical encoded event submitted by each successful `events.create`, before transport fragmentation. This is not a durable storage growth counter. |
| `stream_payload_bytes` | Raw bytes in a successful non-empty `streams.write`/`writeMulti` batch, before base64 or fragmentation. Strings use UTF-8. |
| `stream_polls` | Counter increment of 1 per live `streams.get` reader lookup, including empty polls. Does not count chunk reads, cached range hits, client-internal transport retries, or `getChunks` pagination. |
| `stream_lag_chunks` | Committed chunks available beyond the reader's next index at each successful live lookup; zero when caught up or ahead. Measures backlog, not elapsed time. |

The callback receives only `{ name, value }`. There are no user, session, store, agent, or stream labels, and no prompts, credentials, image bytes, tool output, or error text. Keep callbacks fast: synchronous work runs inline. Exceptions and rejected promises are ignored, and promises are never awaited. For an asynchronous exporter, enqueue into a bounded local buffer and drop samples when full rather than blocking the adapter or spawning an unbounded number of requests. Export batches and flush outside the adapter. Samples are process-local, best effort, and not suitable for exact accounting.

The worker accepts older wake envelopes without an enqueue timestamp. This is not an in-place upgrade guarantee: the session append handler now includes a timestamp in its journaled wake send. Replay of an append journal created by an older deployment against the new handler has not been verified. Keep the old deployment available for its in-flight invocations.
