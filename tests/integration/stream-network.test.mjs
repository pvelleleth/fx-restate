import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, request } from "node:http";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createRestateWorld, createStreamService } from "../../dist/index.js";

// Drop a successful ingress response before forwarding its bytes to the reader.
async function ingressProxy(t, target) {
  let dropNext = false;
  const server = createServer((req, res) => {
    const upstream = request(new URL(req.url, target), { method: req.method, headers: req.headers }, reply => {
      if (dropNext && reply.statusCode === 200) {
        dropNext = false;
        reply.resume();
        res.destroy();
      } else {
        res.writeHead(reply.statusCode, reply.headers);
        reply.pipe(res);
      }
    });
    upstream.on("error", err => res.destroy(err));
    req.pipe(upstream);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise(resolve => { server.close(resolve); server.closeAllConnections(); }));
  return { url: `http://127.0.0.1:${server.address().port}`, dropNextResponse() { dropNext = true; },
    get faultConsumed() { return !dropNext; } };
}

const config = { store: "alpha", streamName: "NetworkStreams", sessionName: "Sessions", deliveryName: "Delivery" };
const run = "wrun_1234567890";
const name = "ui";
const chunks = [Buffer.from("first\n"), Buffer.from([0, 255]), Buffer.alloc(0), Buffer.from("final\n")];

test("T10: stream reads survive ingress disconnects without changing durable chunks", { timeout: 120000 }, async t => {
  const service = createStreamService(config.streamName, config.store);
  const env = await RestateTestEnvironment.start({ services: [service], container: () => new RestateContainer("1.7.9") });
  t.after(() => env.stop());
  const proxy = await ingressProxy(t, env.baseUrl());
  const open = connection => {
    const world = createRestateWorld(connection, config);
    t.after(() => world.close());
    return world.streams;
  };
  const direct = open({ url: env.baseUrl() });
  const noRetry = open({ url: proxy.url, retry: false });
  await direct.writeMulti(run, name, chunks.slice(0, 3));
  const first = await noRetry.getChunks(run, name, { limit: 1 });
  assert.deepEqual(first.data, [{ index: 0, data: chunks[0] }]);
  assert.ok(first.cursor);
  const reader = (await noRetry.get(run, name)).getReader();
  assert.deepEqual((await reader.read()).value, chunks[0]);
  proxy.dropNextResponse();
  await assert.rejects(reader.read());
  assert.ok(proxy.faultConsumed);
  await assert.rejects(reader.closed);

  // The reader failed, not the stream: another client can still append and close it.
  await direct.write(run, name, chunks[3]);
  await direct.close(run, name);
  const recovered = open({ url: proxy.url });
  const page = await recovered.getChunks(run, name, { cursor: first.cursor });
  assert.deepEqual(page.data, chunks.slice(1).map((data, i) => ({ index: i + 1, data })));
  assert.equal(page.done, true);
  assert.equal(page.hasMore, false);
  assert.equal(page.cursor, null);

  const resumed = (await recovered.get(run, name, first.data[0].index + 1)).getReader();
  proxy.dropNextResponse(); // Default retries should hide a transient disconnect.
  for (const expected of chunks.slice(1)) assert.deepEqual(await resumed.read(), { done: false, value: expected });
  assert.ok(proxy.faultConsumed);
  assert.equal((await resumed.read()).done, true);
  assert.deepEqual((await direct.getChunks(run, name)).data, chunks.map((data, index) => ({ index, data })));
});
