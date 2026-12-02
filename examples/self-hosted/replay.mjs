// Snapshot the committed UI without waiting for a live session's stream to close.
import { createRestateWorld } from "@pvelleleth/fx-restate";
import { config, ingress } from "./config.mjs";

const runId = process.argv[2];
if (!/^wrun_[A-Za-z0-9]{10,64}$/.test(runId ?? "")) throw new Error("Usage: node examples/self-hosted/replay.mjs <runId>");
const ui = runId.replace("wrun_", "strm_") + "_user_" + Buffer.from("libfx-ui").toString("base64url");
const backend = createRestateWorld(ingress, config);
try {
  let cursor;
  do {
    const page = await backend.streams.getChunks(runId, ui, { limit: 32, cursor });
    if (!cursor && !page.data.length) throw new Error("No committed UI for " + runId);
    for (const chunk of page.data) process.stdout.write(chunk.data);
    cursor = page.cursor;
  } while (cursor);
} finally {
  await backend.close();
}
