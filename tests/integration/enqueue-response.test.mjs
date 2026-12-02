import assert from "node:assert/strict";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createDeliveryService, createQueueTransport } from "../../dist/index.js";

test("a keyed producer retry recovers the accepted invocation after losing its enqueue response", { timeout: 90000 }, async t => {
  const store = "enqueue", runId = "wrun_Enqueue0001", requestId = "one";
  const message = { runId, requestId, input: { type: "prompt", sessionId: runId, messageId: requestId, agent: "helper", store } };
  const deliveries = [];
  let wake;
  const delivery = createDeliveryService("EnqueueResponse", store, req => wake(req));
  const env = await RestateTestEnvironment.start({ services: [delivery], container: () => new RestateContainer("1.7.9") });
  t.after(() => env.stop());

  const url = env.baseUrl();
  const clean = createQueueTransport({ url }, store, delivery.name);
  wake = clean.createQueueHandler("__libfx_wkf_workflow_", async (value, meta) => {
    deliveries.push({ value, ...meta });
  });
  // Only the fault injector sees this receipt. The producer gets a transport
  // failure, and the replacement producer has only the original logical key.
  let lostReceipt;
  const dropped = "enqueue response lost after acceptance";
  const faulty = createQueueTransport({ url, retry: false, async fetch(...args) {
    const response = await fetch(...args);
    assert.equal(response.status, 202);
    lostReceipt = await response.json();
    throw new TypeError(dropped);
  } }, store, delivery.name);
  const send = producer => producer.queue("__libfx_wkf_workflow_session", message, { idempotencyKey: `${runId}:prompt:${requestId}` });
  await assert.rejects(send(faulty), new RegExp(dropped));
  assert.match(lostReceipt.invocationId, /^inv_/);

  const receipt = await send(clean);
  assert.equal(receipt.messageId, lostReceipt.invocationId);
  const attached = await fetch(`${url}/restate/invocation/${receipt.messageId}/attach`, { signal: AbortSignal.timeout(30000) });
  assert.equal(attached.status, 200, await attached.text());
  assert.deepEqual(deliveries, [{ value: message, messageId: receipt.messageId, attempt: 1 }]);
});
