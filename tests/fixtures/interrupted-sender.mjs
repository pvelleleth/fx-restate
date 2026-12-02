import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createRestateWorld } from "../../dist/index.js";

const [url, runId, image] = process.argv.slice(2);
const store = "alpha";
const backend = createRestateWorld({ url }, { store, sessionName: "SessionTest", deliveryName: "WakeTest", streamName: "StreamTest" });
const unexpected = () => { throw new Error("Sender reached an unexpected operation"); };
const agent = createFxAgent({
  name: "helper",
  durability: world({
    ...backend,
    events: {
      ...backend.events,
      async create(...args) {
        const result = await backend.events.create(...args);
        if (result.event.eventType === "step_created") {
          // A fork's IPC channel starts unreferenced. Keep the process at the
          // fault boundary until SIGKILL rather than racing Node's idle exit.
          process.channel.ref();
          process.send({ committed: result.event.eventId });
          await new Promise(() => {});
        }
        return result;
      },
    },
    queue: unexpected,
  }, { store, queueDurable: true }),
});
await agent.session(runId).prompt([{ type: "text", text: "remember this prompt" },
  { type: "image", mimeType: "image/png", data: image }], { messageId: "p1" }).accepted;
