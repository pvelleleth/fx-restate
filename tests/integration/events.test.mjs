import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import http from "node:http";
import { createHash, randomUUID } from "node:crypto";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { connect } from "@restatedev/restate-sdk-clients";
import { encodeEvent } from "../../dist/event-codec.js";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createDeliveryService, createEventStore, createRestateWorld, createStreamService, createSessionService } from "../../dist/index.js";

const config = { store: "alpha", sessionName: "SessionTest", deliveryName: "WakeTest", streamName: "StreamTest" };
const newRun = () => "wrun_" + randomUUID().replaceAll("-", "");
const logEvent = entry => ({ eventType: "step_created", correlationId: "step_" + randomUUID(),
  eventData: { stepName: "fx.log", input: Buffer.from(JSON.stringify(entry)) } });
const creation = { eventType: "run_created", eventData: { deploymentId: "test", workflowName: "libfx/session", input: Buffer.from("{}") } };

test("session object on Restate", { timeout: 180000 }, async t => {
  const session = createSessionService(config.sessionName, config.store, config.deliveryName);
  let wake;
  const delivery = createDeliveryService(config.deliveryName, config.store, req => wake(req));
  const env = await RestateTestEnvironment.start({ services: [session, delivery, createStreamService(config.streamName, config.store)],
    container: () => new RestateContainer("1.7.9").alwaysReplay(), alwaysReplay: true });
  t.after(() => env.stop());
  const connection = { url: env.baseUrl() };
  const backend = createRestateWorld(connection, config);
  t.after(() => backend.close());
  const { events } = backend;

  await t.test("kills a real libfx sender after commit and recovers its turn", { timeout: 60000 }, async t => {
    const runId = newRun();
    const calls = [];
    const model = http.createServer(async (req, res) => {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      calls.push(JSON.parse(Buffer.concat(chunks).toString()));
      res.writeHead(200, { "content-type": "text/event-stream" });
      for (const [delta, finish_reason] of [[{ role: "assistant", content: "recovered" }, null], [{}, "stop"]]) {
        res.write("data: " + JSON.stringify({ id: "answer", model: "test", object: "chat.completion.chunk",
          choices: [{ index: 0, delta, finish_reason }] }) + "\n\n");
      }
      res.end("data: [DONE]\n\n");
    });
    model.listen(0, "127.0.0.1");
    await once(model, "listening");
    t.after(() => model.close());
    const image = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/XioAAAAASUVORK5CYII=";
    const worker = createFxAgent({
      name: "helper", model: "test",
      provider: { name: "fixture", baseUrl: "http://127.0.0.1:" + model.address().port,
        models: { test: { contextWindow: 8192, supportsToolUse: true, supportsVision: true } } },
      durability: world(backend, { store: config.store, queueDurable: true }),
    });
    t.after(() => worker.close());
    const gate = Promise.withResolvers();
    t.after(() => gate.resolve());
    let deliveries = 0;
    wake = async req => {
      await gate.promise;
      deliveries++;
      return worker.wakeHandler()(req);
    };
    const child = fork(new URL("../fixtures/interrupted-sender.mjs", import.meta.url), [connection.url, runId, image], { stdio: ["ignore", "inherit", "inherit", "ipc"] });
    t.after(() => child.kill("SIGKILL"));
    const exited = once(child, "exit");
    const committed = await Promise.race([once(child, "message"), exited.then(() => { throw new Error("Sender exited before commit"); })]);
    assert.match(committed[0].committed, /^evnt_0+3$/);
    child.kill("SIGKILL");
    assert.equal((await exited)[1], "SIGKILL");
    gate.resolve();

    const message = { runId, requestId: "p1", input: { sessionId: runId, type: "prompt", messageId: "p1", agent: "helper", store: config.store } };
    const queueArgs = ["__libfx_wkf_workflow_session", message, { idempotencyKey: runId + ":prompt:p1" }];
    // Read the durable receipt only after independent evidence of execution.
    const view = createRestateWorld(connection, config);
    t.after(() => view.close());
    const ui = runId.replace("wrun_", "strm_") + "_user_bGliZngtdWk";
    const reader = (await view.streams.get(runId, ui)).getReader();
    const timeout = setTimeout(() => void reader.cancel(), 30000);
    const lines = [];
    try {
      while (!lines.some(line => line.includes("turn_end"))) {
        const { value, done } = await reader.read();
        assert.equal(done, false, "Timed out waiting for durable UI output");
        lines.push(Buffer.from(value).toString());
      }
    } finally {
      clearTimeout(timeout);
      await reader.cancel();
    }
    assert.ok(lines.some(line => line.includes("recovered")), JSON.stringify(lines));
    const replay = await view.streams.getChunks(runId, ui);
    assert.deepEqual(replay.data.slice(0, lines.length).map(c => c.data.toString()), lines);
    assert.equal(calls.length, 1);
    assert.match(JSON.stringify(calls[0].messages), /remember this prompt/);
    const modelImage = calls[0].messages.flatMap(m => m.content).find(b => b.type === "image_url");
    assert.equal(modelImage?.image_url.url, "data:image/png;base64," + image);
    const bytes = Buffer.from(image, "base64");
    const imageKey = "libfx-image-" + createHash("sha256").update(bytes).digest("hex");
    const imageStream = runId.replace("wrun_", "strm_") + "_user_" + Buffer.from(imageKey).toString("base64url");
    assert.deepEqual((await view.streams.getChunks(runId, imageStream)).data, [{ index: 0, data: bytes }]);
    const sent = await backend.queue(...queueArgs);
    const response = await fetch(connection.url + "/restate/invocation/" + sent.messageId + "/attach", { signal: AbortSignal.timeout(15000) });
    assert.equal(response.status, 200, await response.text());
    assert.deepEqual(await createEventStore(connection, config).queue(...queueArgs), sent);
    assert.equal(deliveries, 1);
    const entries = (await events.list({ runId })).data.filter(e => e.eventType === "step_created").map(e => JSON.parse(e.eventData.input.toString()));
    const inputs = entries.filter(e => e.k === "input");
    assert.equal(inputs.length, 1);
    const retry = await events.create(runId, logEvent(inputs[0]));
    assert.equal(retry.allocated, 0);
    assert.equal(retry.event.eventId, committed[0].committed);
    await assert.rejects(events.create(runId, logEvent({ ...inputs[0], input: "changed" })), { status: 409 });
    assert.ok(entries.some(e => e.k === "record"));
  });

  await t.test("serializes rival writers, rejects a zombie and preserves pagination", async () => {
    const runId = newRun();
    const other = createEventStore(connection, config).events;
    await assert.rejects(events.list({ runId }), { status: 404 });
    await events.create(runId, creation);
    await assert.rejects(events.create(runId, creation), { status: 409 });
    const race = await Promise.allSettled([events, other].map((client, i) => client.create(runId,
      logEvent({ k: "lease", holder: String(i), a: null }), { inBand: true, expectedSeqInBand: 1 })));
    assert.equal(race.filter(r => r.status === "fulfilled").length, 1);
    assert.equal(race.find(r => r.status === "rejected").reason.code, "in-band-superseded");
    const next = await other.create(runId, logEvent({ k: "lease", holder: "takeover", a: "2" }), { inBand: true, expectedSeqInBand: 2 });
    const before = await events.list({ runId });
    assert.deepEqual(before.snapshot, { seq: 3, seqInBand: 3 });
    await assert.rejects(events.create(runId, logEvent({ k: "record", key: "old", a: "2" })), { code: "FX_FENCED" });
    const losingHolder = race[0].status === "fulfilled" ? "0" : "1";
    await assert.rejects(events.create(runId, logEvent({ k: "checkpoint", through: "2", data: "old",
      lease: { holder: losingHolder } })), { code: "FX_FENCED" });
    assert.deepEqual(await events.list({ runId }), before);
    const input = logEvent({ k: "record", key: "current", a: "3" });
    const write = await events.create(runId, input);
    assert.equal((await other.create(runId, input)).event.eventId, write.event.eventId);
    const page = await events.list({ runId, pagination: { limit: 1, sortOrder: "desc" } });
    assert.deepEqual(page.data[0], write.event);
    assert.equal((await events.list({ runId, pagination: { cursor: page.cursor, limit: 1 } })).data[0].eventId, next.event.eventId);
  });

  await t.test("partial staging stays invisible and another client can finish the upload", async () => {
    const runId = newRun();
    await events.create(runId, creation);
    const item = logEvent({ k: "checkpoint", through: null, data: "long enough to span fragments".repeat(10) });
    const bytes = encodeEvent(item);
    const blob = { length: bytes.length, size: 128, digest: createHash("sha256").update(bytes).digest("hex") };
    const key = Buffer.from(JSON.stringify([config.store, runId])).toString("base64url");
    const raw = connect(connection).objectClient(session, key);
    await raw.stage({ blob, index: 0, data: bytes.subarray(0, 128).toString("base64") });
    await assert.rejects(raw.append({ blob }), { status: 409 });
    assert.equal((await events.list({ runId })).snapshot.seq, 1);
    const retry = createEventStore(connection, { ...config, fragmentBytes: 128 });
    const result = await retry.events.create(runId, item);
    assert.deepEqual((await events.list({ runId })).data[0], result.event);
    const otherStore = createEventStore(connection, { ...config, store: "another" });
    await assert.rejects(otherStore.events.list({ runId }), { status: 400 });
  });

  await t.test("reassembles a checkpoint larger than the RPC budget from immutable fragments", async () => {
    const runId = newRun();
    await events.create(runId, creation);
    const large = logEvent({ k: "checkpoint", through: null, data: "α".repeat(610000) });
    const first = await events.create(runId, large);
    const list = await createEventStore(connection, config).events.list({ runId });
    assert.deepEqual(list.data[0], first.event);
    assert.deepEqual(list.data[0].eventData.input, large.eventData.input);
    assert.equal(list.snapshot.seq, 2);
  });
});
