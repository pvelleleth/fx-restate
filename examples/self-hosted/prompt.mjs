import { randomUUID } from "node:crypto";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createRestateWorld } from "@pvelleleth/fx-restate";
import { config, ingress, agentName } from "./config.mjs";

const backend = createRestateWorld(ingress, config);
const agent = createFxAgent({ name: agentName, durability: world(backend, { store: config.store, queueDurable: true }) });
const runId = "wrun_" + randomUUID().replaceAll("-", "");
const timeout = setTimeout(() => { console.error("Timed out; inspect worker logs and deployment registration for " + runId); process.exit(1); }, 60000);
try {
  const turn = agent.session(runId).prompt("Say hello.", { messageId: "hello" });
  await turn.accepted;
  console.log(`Accepted ${runId}`);
  const result = await turn.result;
  if (result.stopReason !== "end_turn") throw new Error(`Unexpected stop reason: ${result.stopReason}`);
  console.log(`Completed ${runId}: ${result.stopReason}`);
} finally {
  await agent.close();
  await backend.close();
  clearTimeout(timeout);
}
