import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createFxAgent } from "libfx";
import { local } from "libfx/durable-local";
import { world } from "libfx/durable-world";
import { createDeliveryService, createRestateWorld, createSessionService, createStreamService } from "../../dist/index.js";

const messageId = "question", prompt = "Name one color.", reply = "Blue.";
const config = { store: "lostack", sessionName: "AckSession", streamName: "AckStream", deliveryName: "AckWake" };

async function runPrompt(agent, runId) {
  const turn = agent.session(runId).prompt(prompt, { messageId });
  const [result, ndjson] = await Promise.all([turn.result, new Response(turn.readable).text()]);
  const events = ndjson.trim().split("\n").map(line => JSON.parse(line));
  return { messageId: result.messageId, stopReason: result.stopReason,
    text: events.filter(e => e.type === "text_delta").map(e => e.delta).join("") };
}

test("T04: losing the acknowledgement after a completed libfx turn preserves the reference World outcome", { timeout: 90000 }, async t => {
  const requests = [];
  const model = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    requests.push(JSON.parse(Buffer.concat(chunks).toString()).messages);
    res.writeHead(200, { "content-type": "text/event-stream" });
    for (const [delta, finish_reason] of [[{ role: "assistant", content: reply }, null], [{}, "stop"]]) {
      res.write("data: " + JSON.stringify({ id: "answer", object: "chat.completion.chunk", model: "test",
        choices: [{ index: 0, delta, finish_reason }] }) + "\n\n");
    }
    res.end("data: [DONE]\n\n");
  });
  model.listen(0, "127.0.0.1");
  await once(model, "listening");
  t.after(() => { model.close(); model.closeAllConnections(); });
  const options = { name: "helper", model: "test", provider: { name: "fixture", baseUrl: "http://127.0.0.1:" + model.address().port,
    models: { test: { contextWindow: 8192 } } } };
  const dir = await mkdtemp(join(tmpdir(), "fx-local-reference-"));
  const reference = createFxAgent({ ...options, durability: local({ dir }) });
  let expected, runId;
  try { runId = await reference.newSessionId(); expected = await runPrompt(reference, runId); }
  finally { await reference.close(); await rm(dir, { recursive: true, force: true }); }
  assert.deepEqual(expected, { messageId, stopReason: "end_turn", text: reply });
  assert.equal(requests.length, 1);

  const completed = Promise.withResolvers(), dropAck = Promise.withResolvers();
  const deliveries = [];
  let agent;
  const service = createDeliveryService(config.deliveryName, config.store, async request => {
    const { messageId: invocation, attempt } = await request.clone().json();
    const response = await agent.wakeHandler()(request);
    deliveries.push({ invocation, attempt, status: response.status });
    if (deliveries.length === 1) {
      completed.resolve(deliveries[0]);
      await dropAck.promise;
      throw new Error("Simulated lost wake acknowledgement");
    }
    return response;
  });
  const env = await RestateTestEnvironment.start({ services: [service,
    createSessionService(config.sessionName, config.store, config.deliveryName), createStreamService(config.streamName, config.store)],
    container: () => new RestateContainer("1.7.9").alwaysReplay(), alwaysReplay: true });
  t.after(() => env.stop());
  const backend = createRestateWorld({ url: env.baseUrl() }, config);
  agent = createFxAgent({ ...options, durability: world(backend, { store: config.store, queueDurable: true }) });
  t.after(async () => { await agent.close(); await backend.close(); });
  const snapshot = async () => {
    const name = runId.replace("wrun_", "strm_") + "_user_bGliZngtdWk";
    const { data, hasMore } = await backend.streams.getChunks(runId, name, { limit: 100 });
    assert.equal(hasMore, false);
    return { checkpoint: await agent.session(runId).checkpoint(), stream: data.map(c => c.data.toString()) };
  };
  let before, first;
  try {
    const [actual, delivery] = await Promise.all([runPrompt(agent, runId), completed.promise]);
    first = delivery;
    assert.equal(first.status, 204);
    assert.deepEqual(actual, expected);
    before = await snapshot();
    assert.ok(before.checkpoint.byteLength > 0);
    const ends = before.stream.map(line => JSON.parse(line)).filter(e => e.type === "turn_end");
    assert.deepEqual(ends.map(e => [e.messageId, e.stopReason]), [[messageId, "end_turn"]]);
  } finally { dropAck.resolve(); }
  const attached = await fetch(env.baseUrl() + "/restate/invocation/" + first.invocation + "/attach", { signal: AbortSignal.timeout(30000) });
  assert.equal(attached.status, 200, await attached.text());
  // Retrying an unjournaled ctx.run re-enters the SAME logical delivery attempt.
  assert.deepEqual(deliveries, [first, first]);
  assert.deepEqual(await snapshot(), before);
  assert.deepEqual(requests, [requests[0], requests[0]], "same model input as reference; no extra model call on redelivery");
});
