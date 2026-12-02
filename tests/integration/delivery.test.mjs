import assert from "node:assert/strict";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createDeliveryService, createQueueTransport } from "../../dist/index.js";

test("Restate accepts a deduplicated wake and replays a delayed second delivery", { timeout: 120000 }, async (t) => {
  const store = "payments";
  const runId = "wrun_0123456789";
  const message = { runId, requestId: "p1", input: { type: "prompt", sessionId: runId, messageId: "p1", agent: "helper", store } };
  const deliveries = [];
  const samples = [];
  let wake;
  const service = createDeliveryService("DeliveryTest", store, req => wake(req), { metrics: sample => { samples.push(sample); } });
  const env = await RestateTestEnvironment.start({
    services: [service],
    alwaysReplay: true,
    container: () => new RestateContainer("1.7.9").alwaysReplay(),
  });
  t.after(() => env.stop());
  const queue = createQueueTransport({ url: env.baseUrl() }, store, service.name);
  wake = queue.createQueueHandler("__libfx_wkf_workflow_", async (value, meta) => {
    assert.deepEqual(value, message);
    deliveries.push(meta);
    return meta.attempt === 1 ? { timeoutSeconds: 0.15 } : undefined;
  });
  const send = () => queue.queue("__libfx_wkf_workflow_session", message, { idempotencyKey: "one" });
  const sent = await send();
  assert.deepEqual(await send(), sent);
  const response = await fetch(env.baseUrl() + "/restate/invocation/" + sent.messageId + "/attach", { signal: AbortSignal.timeout(30000) });
  assert.equal(response.status, 200, await response.text());
  assert.deepEqual(deliveries, [1, 2].map(attempt => ({ messageId: sent.messageId, attempt })));
  assert.deepEqual(samples.filter(s => s.name === "delivery_attempts").map(s => s.value), [1, 1]);
  const ages = samples.filter(s => s.name === "queue_age_ms");
  assert.equal(ages.length, 2);
  assert.ok(ages.every(s => Number.isSafeInteger(s.value) && s.value >= 0));
});
