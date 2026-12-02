import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createDeliveryService, createRestateWorld, createSessionService, createStreamService } from "../../dist/index.js";

async function deploy(t, stores) {
  const configs = stores.map(store => ({ store, sessionName: store + "Session", streamName: store + "Stream", deliveryName: store + "Wake" }));
  const handlers = new Map();
  const env = await RestateTestEnvironment.start({
    services: configs.flatMap(c => [createSessionService(c.sessionName, c.store, c.deliveryName), createStreamService(c.streamName, c.store),
      createDeliveryService(c.deliveryName, c.store, req => handlers.get(c.store)(req))]),
    container: () => new RestateContainer("1.7.9").alwaysReplay(), alwaysReplay: true,
  });
  const url = env.baseUrl();
  const backends = configs.map(config => createRestateWorld({ url }, config));
  t.after(async () => { try { await Promise.all(backends.map(b => b.close())); } finally { await env.stop(); } });
  return { handlers, backends, url };
}

const runId = "wrun_Duplicate01";
const stream = "strm_Duplicate01_user_bGliZngtdWk";
const queue = "__libfx_wkf_workflow_session";
function wake(store) {
  return { runId, requestId: "shared", input: { type: "prompt", sessionId: runId, messageId: "shared", agent: "helper", store } };
}

test("T16: independent stores execute the same logical turn without sharing events, streams or wakes", { timeout: 120000 }, async t => {
  const stores = ["Amber", "Cobalt"];
  const { backends, handlers, url } = await deploy(t, stores);
  const calls = [];
  const model = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const store = req.url.split("/")[1];
    calls.push({ store, messages: JSON.parse(Buffer.concat(chunks)).messages });
    res.writeHead(200, { "content-type": "text/event-stream" });
    for (const [delta, finish_reason] of [[{ role: "assistant", content: `answer-${store}` }, null], [{}, "stop"]]) {
      res.write("data: " + JSON.stringify({ id: "completion", model: "test", object: "chat.completion.chunk", choices: [{ index: 0, delta, finish_reason }] }) + "\n\n");
    }
    res.end("data: [DONE]\n\n");
  });
  model.listen(0, "127.0.0.1");
  await once(model, "listening");
  t.after(() => { model.close(); model.closeAllConnections(); });
  const deliveries = [];
  const agents = stores.map((store, i) => {
    const agent = createFxAgent({ name: "helper", model: "test",
      provider: { name: "fixture", baseUrl: `http://127.0.0.1:${model.address().port}/${store}`, models: { test: { contextWindow: 8192 } } },
      durability: world(backends[i], { store, queueDurable: true, pollMs: 100 }),
    });
    const handle = agent.wakeHandler();
    handlers.set(store, async req => {
      const { messageId, message } = await req.clone().json();
      deliveries.push({ destination: store, messageId, message });
      return handle(req);
    });
    t.after(() => agent.close());
    return agent;
  });
  const receipts = [];
  for (const [i, store] of stores.entries()) {
    const turn = agents[i].session(runId).prompt(`prompt-${store}`, { messageId: "shared" });
    await turn.accepted;
    assert.equal((await turn.result).stopReason, "end_turn");
    const receipt = await backends[i].queue(queue, wake(store), { idempotencyKey: `${runId}:prompt:shared` });
    const response = await fetch(`${url}/restate/invocation/${receipt.messageId}/attach`, { signal: AbortSignal.timeout(15000) });
    assert.equal(response.status, 200, await response.text());
    receipts.push(receipt.messageId);
    if (i === 0) {
      await assert.rejects(backends[1].events.list({ runId }), { status: 404 });
      assert.deepEqual((await backends[1].streams.getChunks(runId, stream)).data, []);
    }
  }
  assert.notEqual(receipts[0], receipts[1]);
  for (const [i, store] of stores.entries()) {
    assert.ok(deliveries.some(d => d.destination === store && d.messageId === receipts[i]));
  }
  for (const delivery of deliveries) assert.deepEqual(delivery.message, wake(delivery.destination));
  assert.deepEqual(calls.map(c => c.store), stores);
  for (const [i, store] of stores.entries()) {
    const other = stores[1 - i];
    const messages = JSON.stringify(calls[i].messages);
    assert.ok(messages.includes(`prompt-${store}`) && !messages.includes(`prompt-${other}`));
    const page = await backends[i].events.list({ runId });
    assert.equal(page.hasMore, false);
    const entries = page.data.filter(e => e.eventType === "step_created").map(e => JSON.parse(e.eventData.input));
    assert.deepEqual(entries.filter(e => e.k === "input").map(e => e.input), [`prompt-${store}`]);
    const ui = await backends[i].streams.getChunks(runId, stream);
    assert.equal(ui.hasMore, false);
    const lines = ui.data.map(c => c.data.toString()).join("");
    assert.ok(lines.includes(`answer-${store}`) && !lines.includes(`answer-${other}`));
  }
});

test("T17: unsupported operations, versions and malformed payloads fail without publishing state", { timeout: 90000 }, async t => {
  const { backends: [backend] } = await deploy(t, ["Validation"]);
  const creation = { eventType: "run_created", specVersion: 9, eventData: { deploymentId: "test", workflowName: "libfx/session", input: Buffer.from("{}") } };
  await assert.rejects(backend.events.create(runId, { ...creation, specVersion: 999 }), { name: "TypeError", message: /version/i });
  await assert.rejects(backend.events.list({ runId }), { status: 404 });
  await backend.events.create(runId, creation);
  const before = await backend.events.list({ runId });
  assert.equal(before.data[0].specVersion, 9);
  await assert.rejects(backend.events.create(runId, { eventType: "run_completed", eventData: { output: "done" } }), TypeError);
  await assert.rejects(backend.events.create(runId, { eventType: "step_created", correlationId: "step_invalid",
    eventData: { stepName: "fx.log", input: Buffer.from("not json") } }), { status: 400 });
  await assert.rejects(backend.events.list({ runId, pagination: { sortOrder: "asc" } }), TypeError);
  assert.throws(() => backend.createQueueHandler("unsupported", () => {}), TypeError);
  await assert.rejects(backend.queue(queue, { ...wake("Validation"), requestId: "mismatch" }), TypeError);
  await assert.rejects(backend.streams.writeMulti(runId, stream, ["otherwise-valid", {}]), TypeError);
  assert.deepEqual(await backend.events.list({ runId }), before);
  assert.deepEqual((await backend.streams.getChunks(runId, stream)).data, []);
});
