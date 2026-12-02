import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createDeliveryService, createRestateWorld, createSessionService, createStreamService } from "@pvelleleth/fx-restate";

const config = { store: "consumer", sessionName: "ConsumerSession", streamName: "ConsumerStream", deliveryName: "ConsumerWake" };

test("the installed package runs a durable libfx turn on Restate", { timeout: 120000 }, async t => {
  const model = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const { messages } = JSON.parse(Buffer.concat(chunks).toString());
    const text = JSON.stringify(messages.at(-1).content).includes("pack smoke prompt") ? "tarball reply" : "unexpected prompt";
    res.writeHead(200, { "content-type": "text/event-stream" });
    for (const choice of [{ delta: { role: "assistant", content: text }, finish_reason: null }, { delta: {}, finish_reason: "stop" }]) {
      res.write("data: " + JSON.stringify({ id: "pack", object: "chat.completion.chunk", model: "test", choices: [{ index: 0, ...choice }] }) + "\n\n");
    }
    res.end("data: [DONE]\n\n");
  });
  model.listen(0, "127.0.0.1");
  await once(model, "listening");
  let env, backend, agent;
  t.after(async () => {
    try { await agent?.close(); } finally {
      try { await backend?.close(); } finally {
        try { await env?.stop(); } finally { model.close(); model.closeAllConnections(); }
      }
    }
  });
  env = await RestateTestEnvironment.start({
    services: [
      createSessionService(config.sessionName, config.store, config.deliveryName),
      createStreamService(config.streamName, config.store),
      createDeliveryService(config.deliveryName, config.store, req => agent.wakeHandler()(req)),
    ],
    container: () => new RestateContainer("1.7.9"),
  });
  backend = createRestateWorld({ url: env.baseUrl() }, config);
  agent = createFxAgent({
    name: "consumer", model: "test",
    provider: { name: "fixture", baseUrl: `http://127.0.0.1:${model.address().port}`, models: { test: { contextWindow: 8192 } } },
    durability: world(backend, { store: config.store, queueDurable: true, pollMs: 100 }),
  });
  const session = agent.session();
  const turn = session.prompt("pack smoke prompt");
  await turn.accepted;
  let reply = "";
  for await (const event of turn) if (event.type === "text_delta") reply += event.delta;
  const result = await turn.result;
  assert.equal(result.stopReason, "end_turn", result.error?.message);
  assert.equal(reply, "tarball reply");
  assert.ok((await session.checkpoint()).byteLength > 0);
});
