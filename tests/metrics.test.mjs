import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { createDeliveryService, createQueueTransport, createRestateWorld } from "../dist/index.js";

const config = { store: "private-store", sessionName: "S", streamName: "T", deliveryName: "D" };
const runId = "wrun_0123456789";
const message = { runId, requestId: "secret", input: { type: "prompt", messageId: "secret", sessionId: runId, agent: "private", store: config.store } };

test("delivery measures physical attempts, including deferred and legacy wakes, without leaking identities", async t => {
  let now = 10_000;
  t.mock.method(Date, "now", () => now);
  let sent;
  const queue = createQueueTransport({ url: "http://test", fetch: async (_, init) => {
    sent = JSON.parse(Buffer.from(init.body));
    return Response.json({ invocationId: "inv1", status: "Accepted" });
  } }, config.store, "D");
  await queue.queue("__libfx_wkf_workflow_session", message);
  assert.equal(sent.enqueuedAt, now);
  const samples = [];
  let attempts = 0;
  const delivery = createDeliveryService("D", config.store, async req => {
    attempts++;
    assert.deepEqual((await req.json()).message, message);
    return attempts === 1 ? Response.json({ timeoutSeconds: 0 }, { status: 202 }) : new Response(null, { status: 204 });
  }, { metrics(sample) { samples.push(sample); throw Error("observer unavailable"); } });
  const ctx = { request: () => ({ id: "inv1" }), run: (_, fn) => fn(), sleep: async () => { now += 100; } };
  now += 5000;
  await delivery.service.deliver(ctx, sent);
  await delivery.service.deliver(ctx, { ...sent, enqueuedAt: now + 1000 }); // producer clock ahead
  await delivery.service.deliver(ctx, message); // queued by an older producer
  assert.equal(attempts, 4);
  const attempt = { name: "delivery_attempts", value: 1 };
  const age = value => ({ name: "queue_age_ms", value });
  assert.deepEqual(samples, [attempt, age(5000), attempt, age(5100), attempt, age(0), attempt]);
});

test("world reports successful append and write sizes and live-reader backlog; sink rejection does not affect callers", async t => {
  const samples = [];
  const text = "雪";
  let polls = 0;
  const world = createRestateWorld({ url: "http://test", retry: false, fetch: async (url, init) => {
    switch (new URL(url).pathname.split("/").at(-1)) {
      case "stage": case "commit": return new Response(null, { status: 204 });
      case "append": return Response.json({ allocated: 1, event: { slot: 1, createdAt: 0, blob: JSON.parse(Buffer.from(init.body)).blob } });
      case "locate": return Response.json(++polls === 1 ? { length: 0, end: 0, ordinal: null, done: false } : { length: 1, end: 1, ordinal: 0, done: true });
      case "fragment": return Response.json({ last: true, data: Buffer.from(text).toString("base64"), digest: createHash("sha256").update(text).digest("hex") });
      default: throw Error("unexpected call");
    }
  } }, { ...config, metrics: async sample => { samples.push(sample); throw Error("export failed"); } });
  t.after(() => world.close());
  const input = { eventType: "run_started" };
  const result = await world.events.create(runId, input);
  assert.equal(result.allocated, 1);
  await world.streams.write(runId, "private-stream", text);
  const reader = (await world.streams.get(runId, "private-stream")).getReader();
  assert.equal(Buffer.from((await reader.read()).value).toString(), text);
  assert.equal((await reader.read()).done, true);
  const latency = samples.shift();
  assert.equal(latency.name, "append_latency_ms");
  assert.ok(Number.isFinite(latency.value) && latency.value >= 0);
  assert.deepEqual(Object.keys(latency).sort(), ["name", "value"]);
  assert.deepEqual(samples, [
    { name: "event_payload_bytes", value: Buffer.byteLength(JSON.stringify(input)) },
    { name: "stream_payload_bytes", value: 3 },
    { name: "stream_polls", value: 1 }, { name: "stream_lag_chunks", value: 0 },
    { name: "stream_polls", value: 1 }, { name: "stream_lag_chunks", value: 1 },
  ]);
});
