import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { createFxAgent } from "libfx";
import { world } from "libfx/durable-world";
import { createDeliveryService, createRestateWorld, createSessionService, createStreamService } from "../../dist/index.js";

const config = { store: "smoke", sessionName: "SmokeSession", streamName: "SmokeStream", deliveryName: "SmokeWake" };
const model = "gpt-6.1-sol";

async function credentials() {
  const dir = process.env.CODEX_HOME ?? join(homedir(), ".codex");
  const { tokens } = JSON.parse(await readFile(join(dir, "auth.json"), "utf8"));
  assert.ok(tokens?.access_token, "Expected a file-backed Codex ChatGPT login");
  return { accessToken: tokens.access_token, accountId: tokens.account_id };
}

async function reply(session, prompt) {
  const turn = session.prompt(prompt);
  let text = "";
  for await (const event of turn) {
    if (event.type === "text_delta") text += event.delta;
  }
  const result = await turn.result;
  assert.equal(result.stopReason, "end_turn", result.error?.message);
  return text.trim();
}

test("Codex recalls the first prompt after reconnecting through a fresh Restate World", {
  timeout: 120000,
  skip: process.env.FX_RESTATE_LIVE_CODEX !== "1" && "Live provider test; set FX_RESTATE_LIVE_CODEX=1 to opt in",
}, async t => {
  let worker;
  const env = await RestateTestEnvironment.start({
    services: [
      createSessionService(config.sessionName, config.store, config.deliveryName),
      createStreamService(config.streamName, config.store),
      createDeliveryService(config.deliveryName, config.store, request => worker.wakeHandler()(request)),
    ],
    container: () => new RestateContainer("1.7.9"),
  });
  function connect() {
    const backend = createRestateWorld({ url: env.baseUrl() }, config);
    const agent = createFxAgent({ name: "smoke", provider: "codex", model, credentials,
      durability: world(backend, { store: config.store, queueDurable: true }) });
    worker = agent;
    return { agent, async close() { try { await agent.close(); } finally { await backend.close(); } } };
  }
  let client;
  try {
    client = connect();
    const first = client.agent.session();
    const marker = "lantern-" + randomBytes(6).toString("hex");
    const ack = await reply(first, "Remember this marker for my next question: " + marker + ". Reply with just OK.");
    assert.match(ack, /^ok[.!]?$/i);
    const id = first.id;
    assert.ok(id);
    const checkpoint = await first.checkpoint();
    assert.ok(checkpoint.byteLength > 0);
    await client.close();
    client = undefined;

    client = connect();
    const reopened = client.agent.session(id);
    assert.deepEqual(await reopened.checkpoint(), checkpoint);
    const recalled = await reply(reopened, "What exact marker did I ask you to remember? Reply with the marker only.");
    assert.equal(recalled, marker);
    t.diagnostic(JSON.stringify({ model, session: id, firstReply: ack, secondReply: recalled }));
  } finally {
    try { await client?.close(); } finally { await env.stop(); }
  }
});
