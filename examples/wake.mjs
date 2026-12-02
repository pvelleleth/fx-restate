// Exercise the real wake route for an unknown input, without credentials or a model.
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createQueueTransport } from "@pvelleleth/fx-restate";

const store = "example";
const transport = createQueueTransport({ url: "http://localhost:8080" }, store, "ExampleDelivery");
const unsupported = () => { throw new Error("Storage is outside this wake example"); };
const agent = createFxAgent({
  name: "example",
  durability: world({
    ...transport,
    events: {
      create: unsupported,
      list() { throw Object.assign(new Error("Missing run"), { status: 404 }); },
    },
    streams: { write: unsupported, get: unsupported, getChunks: unsupported, getInfo: unsupported },
  }, { name: "restate", store }),
  onEvent(event) { if (event.type === "session.refused") console.log(event.reason); },
});
try {
  const runId = "wrun_0123456789";
  const input = { type: "prompt", sessionId: runId, messageId: "p1", agent: agent.name, store };
  const response = await agent.wakeHandler()(new Request("http://libfx.internal/wake", {
    method: "POST",
    body: JSON.stringify({ message: { runId, requestId: "p1", input }, messageId: "delivery1", attempt: 1 }),
  }));
  if (response.status !== 204) throw new Error("Unexpected wake response");
} finally {
  await agent.close();
}
