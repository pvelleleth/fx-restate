// The process killed by the test owns both libfx and the Restate delivery endpoint.
import { once } from "node:events";
import { createServer } from "node:http2";
import { createEndpointHandler } from "@restatedev/restate-sdk";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createDeliveryService, createRestateWorld } from "../../dist/index.js";

const [ingress, upstream, scenario, port, options] = process.argv.slice(2);
const config = JSON.parse(options);
const backend = createRestateWorld({ url: ingress }, config);
const agent = createFxAgent({
  name: "helper", model: "test",
  provider: { name: "fixture", baseUrl: upstream, models: { test: { contextWindow: 8192, supportsToolUse: true } } },
  durability: world(backend, { store: config.store, queueDurable: true, leaseMs: 1500 }),
  tools: [{
    name: "increment", description: "Increment the external counter.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    writes: true, idempotent: scenario === "idempotent",
    async execute(_input, { executionId, signal }) {
      const response = await fetch(upstream + "/effects", {
        method: "POST", signal, headers: { "content-type": "application/json" },
        body: JSON.stringify({ executionId, pid: process.pid }),
      });
      if (!response.ok) throw new Error("Counter request failed");
      return response.text();
    },
  }],
});
const wake = agent.wakeHandler();
const delivery = createDeliveryService(config.deliveryName, config.store, async request => {
  const { messageId, attempt } = await request.clone().json();
  process.send({ kind: "delivery", messageId, attempt });
  return wake(request);
});
const server = createServer(createEndpointHandler({ services: [delivery] }));
server.listen(Number(port));
await once(server, "listening");
process.send({ kind: "ready", port: server.address().port });
