import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import http from "node:http";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createRestateWorld, createSessionService, createStreamService } from "../../dist/index.js";

const config = { store: "workers", sessionName: "CrashSession", streamName: "CrashStream", deliveryName: "CrashDelivery" };
const runId = "wrun_0123456789";
const promptId = "prompt1";
const toolCallId = "call_counter";
const resultText = "counter receipt #1";
const scenarios = {
  model: "mid-model crash preserves an already completed non-idempotent tool result",
  idempotent: "ambiguous idempotent tool retries with the same execution ID",
  nonidempotent: "ambiguous non-idempotent tool reports an error without repeating the effect",
};

async function bounded(promise, ms, label) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("Timed out waiting for " + label)), ms);
    })]);
  } finally { clearTimeout(timer); }
}

function streamChunk(res, delta, finish_reason = null) {
  res.write("data: " + JSON.stringify({ id: "completion", object: "chat.completion.chunk", model: "test",
    choices: [{ index: 0, delta, finish_reason }] }) + "\n\n");
}

// A separate HTTP service owns the side effect and its receipts across both worker
// lifetimes. Only the idempotent tool gets downstream duplicate suppression.
function externalService(scenario) {
  const boundary = Promise.withResolvers();
  const modelCalls = [];
  const toolCalls = [];
  const receipts = new Map();
  let counter = 0;
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    if (req.url === "/effects") {
      const { executionId, pid } = body;
      toolCalls.push({ executionId, pid });
      if (scenario !== "idempotent" || !receipts.has(executionId)) {
        receipts.set(executionId, "counter receipt #" + ++counter);
      }
      if (scenario !== "model" && toolCalls.length === 1) {
        boundary.resolve();
        return; // Effect applied. Withhold the response so libfx cannot store a result.
      }
      res.end(receipts.get(executionId));
      return;
    }
    if (req.url !== "/chat/completions") { res.writeHead(404).end(); return; }
    modelCalls.push(body.messages);
    res.writeHead(200, { "content-type": "text/event-stream" });
    if (modelCalls.length === 1) {
      streamChunk(res, { role: "assistant", tool_calls: [{ index: 0, id: toolCallId, type: "function",
        function: { name: "increment", arguments: "{}" } }] });
      streamChunk(res, {}, "tool_calls");
    } else if (scenario === "model" && modelCalls.length === 2) {
      streamChunk(res, { role: "assistant", content: "working" });
      boundary.resolve();
      return; // Leave the actual model call in flight across SIGKILL.
    } else {
      streamChunk(res, { role: "assistant", content: "Recovery complete." });
      streamChunk(res, {}, "stop");
    }
    res.end("data: [DONE]\n\n");
  });
  return { server, boundary: boundary.promise, modelCalls, toolCalls, count: () => counter };
}

async function launchWorker(t, ingress, upstream, scenario, port, deliveries) {
  const ready = Promise.withResolvers();
  const child = fork(new URL("../fixtures/crash-worker.mjs", import.meta.url),
    [ingress, upstream, scenario, String(port), JSON.stringify(config)], { stdio: ["ignore", "ignore", "inherit", "ipc"] });
  const exited = once(child, "exit");
  child.on("message", msg => {
    if (msg.kind === "ready") ready.resolve(msg.port);
    if (msg.kind === "delivery") deliveries.push({ ...msg, pid: child.pid });
  });
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exited;
  });
  const listening = await bounded(Promise.race([ready.promise, exited.then(code => { throw new Error("Worker exited: " + code); })]), 10000, "worker startup");
  return { child, port: listening, exited };
}

for (const [scenario, description] of Object.entries(scenarios)) {
  test(description, { timeout: 90000 }, async t => {
    const env = await RestateTestEnvironment.start({
      services: [createSessionService(config.sessionName, config.store, config.deliveryName), createStreamService(config.streamName, config.store)],
      container: () => new RestateContainer("1.7.9").alwaysReplay(),
    });
    t.after(() => env.stop());
    const backend = createRestateWorld({ url: env.baseUrl() }, config);
    t.after(() => backend.close());
    const external = externalService(scenario);
    external.server.listen(0, "127.0.0.1");
    await once(external.server, "listening");
    t.after(() => { external.server.close(); external.server.closeAllConnections(); });
    const upstream = "http://127.0.0.1:" + external.server.address().port;
    const deliveries = [];
    const first = await launchWorker(t, env.baseUrl(), upstream, scenario, 0, deliveries);
    const registration = await fetch(env.adminAPIBaseUrl() + "/deployments", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ uri: "http://host.docker.internal:" + first.port }),
    });
    assert.equal(registration.status, 201, await registration.text());
    const sender = createFxAgent({ name: "helper", durability: world(backend, { store: config.store, queueDurable: true }) });
    t.after(() => sender.close());
    await sender.session(runId).prompt("Increment the counter once.", { messageId: promptId }).accepted;
    const receipt = await backend.queue("__libfx_wkf_workflow_session", {
      runId, requestId: promptId, input: { type: "prompt", messageId: promptId, sessionId: runId, agent: "helper", store: config.store },
    }, { idempotencyKey: runId + ":prompt:" + promptId });
    await bounded(external.boundary, 20000, "crash boundary");
    assert.equal(external.count(), 1);
    const ui = runId.replace("wrun_", "strm_") + "_user_bGliZngtdWk";
    const readUI = async () => (await backend.streams.getChunks(runId, ui, { limit: 1000 })).data.map(c => JSON.parse(c.data.toString()));
    // libfx 0.0.18 can pipeline the next model call with the result append.
    // Establish which side of that append we killed, using its pinned record format.
    const readHistory = async () => (await backend.events.list({ runId })).data;
    const logEntries = events => events.filter(e => e.eventType === "step_created").map(e => JSON.parse(e.eventData.input.toString()));
    const hasStoredReceipt = events => logEntries(events).filter(e => e.k === "record").some(record => {
      const journal = JSON.parse(Buffer.from(record.data, "base64").toString());
      return journal.events.some(e => JSON.stringify(e).includes(resultText));
    });
    if (scenario === "model") {
      const deadline = Date.now() + 10000;
      for (;;) {
        if (hasStoredReceipt(await readHistory()) && (await readUI()).some(e => e.type === "tool_end" && !e.isError)) break;
        assert.ok(Date.now() < deadline, "Tool receipt and successful tool_end must commit before the mid-model kill");
        await sleep(30);
      }
    }
    assert.equal(first.child.kill("SIGKILL"), true);
    assert.equal((await first.exited)[1], "SIGKILL");
    const before = await readHistory();
    assert.equal(hasStoredReceipt(before), scenario === "model");
    const interrupted = await readUI();
    assert.ok(interrupted.every(e => e.type !== "turn_end"));
    if (scenario !== "model") assert.ok(interrupted.every(e => e.type !== "tool_end"));

    const replacement = await launchWorker(t, env.baseUrl(), upstream, scenario, first.port, deliveries);
    const completed = await fetch(env.baseUrl() + "/restate/invocation/" + receipt.messageId + "/attach", { signal: AbortSignal.timeout(45000) });
    assert.equal(completed.status, 200, await completed.text());
    assert.notEqual(replacement.child.pid, first.child.pid);
    assert.deepEqual(new Set(deliveries.map(d => d.messageId)), new Set([receipt.messageId]));
    assert.deepEqual(new Set(deliveries.map(d => d.pid)), new Set([first.child.pid, replacement.child.pid]));
    const history = await readHistory();
    assert.deepEqual(history.slice(-before.length), before);
    const entries = logEntries(history);
    assert.equal(entries.filter(e => e.k === "input").length, 1);
    assert.ok(new Set(entries.filter(e => e.k === "lease").map(e => e.holder)).size >= 2);
    const uiEvents = await readUI();
    const ends = uiEvents.filter(e => e.type === "turn_end");
    assert.equal(ends.length, 1);
    assert.equal(ends[0].messageId, promptId);
    assert.equal(ends[0].stopReason, "end_turn");
    assert.ok(uiEvents.some(e => e.type === "text_delta" && e.delta.includes("Recovery complete.")));
    const toolEnd = uiEvents.filter(e => e.type === "tool_end" && e.id === toolCallId);
    assert.equal(toolEnd.length, 1);
    const ambiguous = scenario === "nonidempotent";
    assert.equal(toolEnd[0].isError, ambiguous);
    const finalTool = external.modelCalls.at(-1).find(m => m.role === "tool" && m.tool_call_id === toolCallId);
    assert.ok(finalTool, "Recovered model request must include the original tool result");
    if (ambiguous) {
      assert.match(finalTool.content, /may have partly run/i);
      assert.match(toolEnd[0].content, /may have partly run/i);
    } else {
      assert.ok(finalTool.content.includes(resultText));
      assert.ok(toolEnd[0].content.includes(resultText));
    }
    assert.equal(external.modelCalls.length, scenario === "model" ? 3 : 2);
    if (scenario === "model") {
      const prior = external.modelCalls[1].find(m => m.role === "tool" && m.tool_call_id === toolCallId);
      assert.deepEqual(finalTool, prior);
    }
    assert.deepEqual(external.toolCalls.map(call => call.pid), scenario === "idempotent" ? [first.child.pid, replacement.child.pid] : [first.child.pid]);
    assert.ok(external.toolCalls[0].executionId);
    assert.equal(new Set(external.toolCalls.map(call => call.executionId)).size, 1);
    assert.equal(external.count(), 1);
  });
}
