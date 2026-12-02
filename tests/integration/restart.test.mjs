import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http2";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { createEndpointHandler } from "@restatedev/restate-sdk";
import { createDeliveryService, createRestateWorld, createSessionService, createStreamService } from "../../dist/index.js";

const exec = promisify(execFile);
async function docker(...args) {
  const { stdout } = await exec("docker", args, { timeout: 90000 });
  return stdout.trim();
}

async function ready(admin, ingress) {
  const deadline = Date.now() + 45000;
  let lastError;
  do {
    try {
      const response = await fetch(admin + "/query", {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ query: "SELECT count(*) FROM sys_invocation" }), signal: AbortSignal.timeout(2000),
      });
      if (!response.ok) throw new Error(await response.text());
      await response.arrayBuffer();
      const health = await fetch(ingress + "/restate/health", { signal: AbortSignal.timeout(2000) });
      if (health.ok) return;
      throw new Error(await health.text());
    } catch (err) { lastError = err; }
    await sleep(150);
  } while (Date.now() < deadline);
  throw new Error("Restate did not become ready", { cause: lastError });
}

test("a replacement Restate server recovers data and outstanding wakes from the same volume", { timeout: 180000 }, async t => {
  const volume = "fx-restate-test-" + randomUUID();
  await docker("volume", "create", volume);
  const containers = new Set();
  const clients = [];
  const config = { store: "restart", sessionName: "RestartSession", streamName: "RestartStream", deliveryName: "RestartDelivery", fragmentBytes: 64 };
  const runId = "wrun_1234567890";
  const queue = "__libfx_wkf_workflow_session";
  const observed = [];
  let replacementRunning = false;
  let wake;
  const services = [
    createSessionService(config.sessionName, config.store, config.deliveryName),
    createStreamService(config.streamName, config.store),
    createDeliveryService(config.deliveryName, config.store, request => wake(request)),
  ];
  const worker = createServer(createEndpointHandler({ services }));
  t.after(async () => {
    try {
      await Promise.all(clients.map(client => client.close()));
      for (const id of containers) await docker("rm", "-f", id);
    } finally {
      worker.close();
      await docker("volume", "rm", volume);
    }
  });
  worker.listen(0);
  await once(worker, "listening");

  async function boot() {
    const id = await docker("run", "-d", "--hostname", "restart-node",
      "--mount", `type=volume,src=${volume},dst=/restate-data`,
      "--publish", "127.0.0.1::8080", "--publish", "127.0.0.1::9070",
      "--add-host", "host.docker.internal:host-gateway", "restatedev/restate:1.7.9",
      "--base-dir", "/restate-data", "--node-name", "restart-node", "--default-num-partitions", "2");
    containers.add(id);
    const [details] = JSON.parse(await docker("inspect", id));
    assert.ok(details.Mounts.some(m => m.Type === "volume" && m.Name === volume && m.Destination === "/restate-data"));
    const url = port => "http://127.0.0.1:" + details.NetworkSettings.Ports[port + "/tcp"][0].HostPort;
    const ingress = url(8080);
    const admin = url(9070);
    await ready(admin, ingress);
    const backend = createRestateWorld({ url: ingress }, config);
    clients.push(backend);
    return { id, ingress, admin, backend };
  }

  const first = await boot();
  const firstAttempt = Promise.withResolvers();
  wake = first.backend.createQueueHandler("__libfx_wkf_workflow_", async (message, meta) => {
    observed.push({ request: message.requestId, invocation: meta.messageId, afterRestart: replacementRunning, at: performance.now() });
    if (!replacementRunning) {
      firstAttempt.resolve();
      throw new Error("Hold the pending wake until restart");
    }
  });
  const registration = await fetch(first.admin + "/deployments", {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ uri: "http://host.docker.internal:" + worker.address().port }),
  });
  assert.equal(registration.status, 201, await registration.text());

  const ui = "strm_1234567890_user_bGliZngtdWk";
  const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/XioAAAAASUVORK5CYII=", "base64");
  const imageName = "libfx-image-" + createHash("sha256").update(png).digest("hex");
  const imageStream = "strm_1234567890_user_" + Buffer.from(imageName).toString("base64url");
  const backend = first.backend;
  await backend.events.create(runId, { eventType: "run_created", eventData: {
    deploymentId: "restart-test", workflowName: "libfx/session", input: Buffer.from("{}"),
  } });
  await backend.events.create(runId, { eventType: "run_started" });
  await backend.streams.writeMulti(runId, ui, ["one\n", "two\n"]);
  const firstPage = await backend.streams.getChunks(runId, ui, { limit: 1 });
  assert.equal(firstPage.hasMore, true);
  await backend.streams.write(runId, imageStream, png);
  await backend.streams.close(runId, imageStream);

  const input = { type: "prompt", messageId: "p1", sessionId: runId, agent: "helper", store: config.store };
  const message = { runId, requestId: "p1", input };
  const normal = { idempotencyKey: runId + ":prompt:p1" };
  await backend.events.create(runId, { eventType: "step_created", correlationId: "step_restart_input",
    eventData: { stepName: "fx.log", input: Buffer.from(JSON.stringify({ k: "input", key: "prompt:p1",
      type: "prompt", messageId: "p1", agent: "helper", input: "recover this" })) } });
  const receipt = await backend.queue(queue, message, normal);
  const before = await backend.events.list({ runId });
  assert.equal(before.snapshot.seq, 3);
  await Promise.race([firstAttempt.promise, sleep(10000, undefined, { ref: false }).then(() => { throw new Error("No pending delivery"); })]);

  const delaySeconds = 8;
  const earliest = performance.now() + delaySeconds * 1000;
  const delayed = await backend.queue(queue, message, { idempotencyKey: "explicit-redelivery", delaySeconds });
  assert.notEqual(delayed.messageId, receipt.messageId);
  await backend.close();
  await docker("kill", "--signal=KILL", first.id);
  assert.ok(performance.now() < earliest, "Server must stop before the scheduled delivery is due");
  assert.ok(observed.every(d => d.request === "p1" && d.invocation === receipt.messageId && !d.afterRestart));
  await docker("rm", first.id);
  containers.delete(first.id);

  // The endpoint and its registration URI stay fixed. Only Restate gets a new
  // process and writable container layer. No services or wakes are resubmitted.
  replacementRunning = true;
  const second = await boot();
  assert.notEqual(second.id, first.id);
  const recovered = second.backend;
  assert.deepEqual(await recovered.events.list({ runId }), before);
  assert.deepEqual(await recovered.streams.getInfo(runId, ui), { tailIndex: 1, done: false });
  const resumed = await recovered.streams.getChunks(runId, ui, { cursor: firstPage.cursor });
  assert.deepEqual(resumed.data, [{ index: 1, data: Buffer.from("two\n") }]);
  await recovered.streams.write(runId, ui, "three\n");
  await recovered.streams.close(runId, ui);
  const lines = [];
  for await (const chunk of await recovered.streams.get(runId, ui)) lines.push(chunk.toString());
  assert.deepEqual(lines, ["one\n", "two\n", "three\n"]);
  assert.deepEqual(await recovered.streams.getInfo(runId, imageStream), { tailIndex: 0, done: true });
  assert.deepEqual((await recovered.streams.getChunks(runId, imageStream)).data, [{ index: 0, data: png }]);

  for (const original of [receipt, delayed]) {
    const completed = await fetch(second.ingress + "/restate/invocation/" + original.messageId + "/attach", { signal: AbortSignal.timeout(45000) });
    assert.equal(completed.status, 200, await completed.text());
  }
  const finished = observed.filter(d => d.afterRestart);
  assert.deepEqual(finished.map(d => d.invocation).sort(), [receipt.messageId, delayed.messageId].sort());
  assert.ok(finished.find(d => d.invocation === delayed.messageId).at >= earliest, "Delayed wake ran early");
  assert.deepEqual(await recovered.queue(queue, message, normal), receipt);
});
