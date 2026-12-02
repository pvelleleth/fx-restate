import { once } from "node:events";
import http from "node:http";
import http2 from "node:http2";
import { createEndpointHandler } from "@restatedev/restate-sdk";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createRestateWorld, createDeliveryService, createSessionService, createStreamService } from "@pvelleleth/fx-restate";
import { config, ingress, agentName } from "./config.mjs";

// A deterministic OpenAI-compatible SSE response; no credentials or external LLM.
const model = http.createServer((req, res) => {
  if (req.method !== "POST" || req.url !== "/chat/completions") return res.writeHead(404).end();
  req.resume();
  res.writeHead(200, { "content-type": "text/event-stream" });
  for (const [delta, finish_reason] of [[{ role: "assistant", content: "Hello from Restate." }, null], [{}, "stop"]]) {
    res.write("data: " + JSON.stringify({ id: "demo", object: "chat.completion.chunk", model: "demo", choices: [{ index: 0, delta, finish_reason }] }) + "\n\n");
  }
  res.end("data: [DONE]\n\n");
});
model.listen(0, "127.0.0.1");
await once(model, "listening");
const backend = createRestateWorld(ingress, config);
const agent = createFxAgent({
  name: agentName, model: "demo",
  provider: { name: "scripted", baseUrl: `http://127.0.0.1:${model.address().port}`, models: { demo: { contextWindow: 8192 } } },
  durability: world(backend, { store: config.store, queueDurable: true }),
});
const services = [
  createSessionService(config.sessionName, config.store, config.deliveryName),
  createStreamService(config.streamName, config.store),
  createDeliveryService(config.deliveryName, config.store, agent.wakeHandler()),
];
const worker = http2.createServer(createEndpointHandler({ services }));
// Docker must be able to reach this interface. Do not expose it to untrusted clients.
worker.listen(9080, process.env.WORKER_BIND ?? "127.0.0.1");
await once(worker, "listening");
console.log(`Worker listening at ${worker.address().address}:9080`);
