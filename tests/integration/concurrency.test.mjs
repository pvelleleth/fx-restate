import assert from "node:assert/strict";
import { EventEmitter, on, once } from "node:events";
import http from "node:http";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createDeliveryService, createRestateWorld, createSessionService, createStreamService } from "../../dist/index.js";

const config = { store: "concurrency", sessionName: "ConcurrentSession", streamName: "ConcurrentStream", deliveryName: "ConcurrentWake" };

async function bounded(operation, label) {
  let timer;
  try {
    return await Promise.race([operation, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("Timed out waiting for " + label)), 20000);
    })]);
  } finally { clearTimeout(timer); }
}

async function setup(t) {
  const requests = new EventEmitter();
  const incoming = on(requests, "call");
  const server = http.createServer(async (req, res) => {
    const body = [];
    for await (const bytes of req) body.push(bytes);
    const { messages } = JSON.parse(Buffer.concat(body).toString());
    res.writeHead(200, { "content-type": "text/event-stream" });
    function write(delta, finish_reason = null) {
      res.write("data: " + JSON.stringify({ id: "completion", object: "chat.completion.chunk", model: "test",
        choices: [{ index: 0, delta, finish_reason }] }) + "\n\n");
    }
    write({ role: "assistant", content: "Working. " });
    requests.emit("call", { messages, response: res, finish(text) {
      write({ content: text });
      write({}, "stop");
      res.end("data: [DONE]\n\n");
    } });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { incoming.return(); server.close(); server.closeAllConnections(); });
  let agent;
  const env = await RestateTestEnvironment.start({
    services: [
      createSessionService(config.sessionName, config.store, config.deliveryName),
      createStreamService(config.streamName, config.store),
      createDeliveryService(config.deliveryName, config.store, request => agent.wakeHandler()(request)),
    ],
    container: () => new RestateContainer("1.7.9").alwaysReplay(), alwaysReplay: true,
  });
  t.after(() => env.stop());
  const connection = { url: env.baseUrl() };
  const backend = createRestateWorld(connection, config);
  const observer = createRestateWorld(connection, config);
  t.after(() => Promise.all([backend.close(), observer.close()]));
  agent = createFxAgent({
    name: "helper", model: "test",
    provider: { name: "fixture", baseUrl: "http://127.0.0.1:" + server.address().port, models: { test: { contextWindow: 8192 } } },
    durability: world(backend, { store: config.store, queueDurable: true, pollMs: 100 }),
  });
  t.after(() => agent.close());
  return { agent, observer, nextCall: async label => (await bounded(incoming.next(), label)).value[0] };
}

async function readLog(backend, runId) {
  let cursor;
  const data = [];
  do {
    const page = await backend.events.list({ runId, pagination: { sortOrder: "desc", limit: 20, cursor } });
    data.push(...page.data);
    cursor = page.cursor ?? undefined;
  } while (cursor);
  const entries = [];
  let head = null;
  for (const [i, event] of data.reverse().entries()) {
    assert.equal(event.eventId, "evnt_" + String(i + 1).padStart(26, "0"));
    if (event.eventType !== "step_created") continue;
    const entry = JSON.parse(event.eventData.input.toString());
    if (["lease", "record", "release"].includes(entry.k)) {
      assert.equal(entry.a ?? null, head, "Every writer must continue the last committed chain head");
      head = String(i + 1);
    }
    entries.push(entry);
  }
  return entries;
}

async function readUI(backend, runId) {
  const name = runId.replace("wrun_", "strm_") + "_user_bGliZngtdWk";
  const { data, hasMore } = await backend.streams.getChunks(runId, name, { limit: 1000 });
  assert.equal(hasMore, false);
  return data.map(chunk => JSON.parse(chunk.data.toString()));
}

function lastUser(call) {
  return JSON.stringify(call.messages.findLast(m => m.role === "user")?.content);
}

test("concurrent prompts, steer and cancel preserve session order and reject a stale writer", { timeout: 90000 }, async t => {
  const { agent, observer, nextCall } = await setup(t);
  const runId = "wrun_OneSession01";
  const active = agent.session(runId).prompt("opening request", { messageId: "opening" });
  await active.accepted;
  const initial = await nextCall("opening model request");
  assert.match(lastUser(initial), /opening request/);
  // libfx may issue an early model request while its lease is still being committed.
  const deadline = Date.now() + 15000;
  while (!(await readUI(observer, runId)).some(e => e.type === "text_delta" && e.messageId === "opening")) {
    assert.ok(Date.now() < deadline, "opening turn must hold the lease and be streaming");
    await sleep(30);
  }

  // Independent session handles initiate the writes without awaiting each other.
  const queued = new Map(["left", "right"].map(id => [id, agent.session(runId).prompt("queued-" + id, { messageId: id })]));
  const steer = agent.session(runId).steer("use the blue marker", { messageId: "blue" });
  const stale = observer.events.create(runId, { eventType: "step_created", correlationId: "step_stale",
    eventData: { stepName: "fx.log", input: Buffer.from(JSON.stringify({ k: "record", key: "stale-worker", a: null })) } });
  await bounded(Promise.all([
    ...Array.from(queued.values(), turn => turn.accepted), steer, assert.rejects(stale, { code: "FX_FENCED" }),
  ]), "control and prompt acceptance");
  const steered = await nextCall("steered model request");
  assert.match(lastUser(steered), /use the blue marker/);
  assert.doesNotMatch(JSON.stringify(steered.messages), /queued-(left|right)/);

  await agent.session(runId).cancel();
  assert.equal((await bounded(active.result, "active cancellation")).stopReason, "cancelled");
  const inputs = (await readLog(observer, runId)).filter(e => e.k === "input");
  assert.equal(inputs.length, 5);
  assert.equal(inputs[0].key, "prompt:opening");
  assert.equal(inputs.at(-1).type, "cancel");
  assert.deepEqual(inputs.slice(1, -1).map(e => e.key).sort(), ["prompt:left", "prompt:right", "steer:blue"]);
  const order = inputs.filter(e => e.type === "prompt").map(e => e.messageId).slice(1);
  for (const id of order) {
    const call = await nextCall("queued turn " + id);
    assert.ok(lastUser(call).includes("queued-" + id));
    call.finish("finished-" + id);
    assert.equal((await bounded(queued.get(id).result, "queued turn completion")).stopReason, "end_turn");
  }
  const log = await readLog(observer, runId);
  assert.ok(log.every(e => e.key !== "stale-worker"));
  const ui = await readUI(observer, runId);
  const lifecycle = ui.filter(e => ["turn_start", "turn_end", "user_message"].includes(e.type));
  assert.deepEqual(lifecycle.map(e => [e.type, e.messageId]), [
    ["turn_start", "opening"], ["user_message", "opening"], ["turn_end", "opening"],
    ...order.flatMap(id => [["turn_start", id], ["turn_end", id]]),
  ]);
  assert.equal(lifecycle[1].id, "blue");
  assert.equal(lifecycle[1].text, "use the blue marker");
  assert.deepEqual(lifecycle.filter(e => e.type === "turn_end").map(e => e.stopReason), ["cancelled", "end_turn", "end_turn"]);
});

test("a second session completes while the first session's model request remains open", { timeout: 90000 }, async t => {
  const { agent, observer, nextCall } = await setup(t);
  const a = "wrun_Parallel000A", b = "wrun_Parallel000B";
  // Deliberately reuse the logical message ID to check session isolation.
  const first = agent.session(a).prompt("alpha-only", { messageId: "shared" });
  await first.accepted;
  const held = await nextCall("first session");
  assert.match(lastUser(held), /alpha-only/);
  const second = agent.session(b).prompt("beta-only", { messageId: "shared" });
  await bounded(second.accepted, "second session acceptance");
  const concurrent = await nextCall("overlapping second session");
  assert.match(lastUser(concurrent), /beta-only/);
  assert.doesNotMatch(JSON.stringify(concurrent.messages), /alpha-only/);
  concurrent.finish("beta-finished");
  assert.equal((await bounded(second.result, "second session completion")).stopReason, "end_turn");
  assert.ok(!held.response.destroyed && !held.response.writableEnded, "First session must still be in flight");
  assert.ok((await readUI(observer, a)).every(e => e.type !== "turn_end"));
  held.finish("alpha-finished");
  assert.equal((await bounded(first.result, "first session completion")).stopReason, "end_turn");
  for (const [runId, own, other] of [[a, "alpha", "beta"], [b, "beta", "alpha"]]) {
    const inputs = (await readLog(observer, runId)).filter(e => e.k === "input");
    assert.deepEqual(inputs.map(e => [e.key, e.input]), [["prompt:shared", own + "-only"]]);
    const ui = await readUI(observer, runId);
    assert.equal(ui.filter(e => e.type === "turn_end").length, 1);
    assert.ok(ui.some(e => e.type === "text_delta" && e.delta.includes(own + "-finished")));
    assert.ok(!JSON.stringify(ui).includes(other + "-"));
  }
});
