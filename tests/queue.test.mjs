import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import test from "node:test";
import { createQueueTransport } from "../dist/index.js";

const queue = createQueueTransport({ url: "http://localhost:8080" }, "one", "Delivery");
const runId = "wrun_0123456789";
const input = { type: "prompt", messageId: "p1", sessionId: runId, agent: "bot", store: "one" };
const message = { runId, requestId: "p1", input };
const request = (message, attempt = 1) => new Request("http://local/wake", {
  method: "POST", body: JSON.stringify({ messageId: "invocation", attempt, message }),
});
test("rejects cross-store and inconsistent identities before routing", async () => {
  const handler = queue.createQueueHandler("__libfx_wkf_workflow_", () => assert.fail("delivered"));
  for (const invalid of [{ ...message, input: { ...input, store: "two" } }, { ...message, requestId: "wrong" }]) {
    assert.equal((await handler(request(invalid))).status, 400);
    await assert.rejects(queue.queue("__libfx_wkf_workflow_session", invalid), TypeError);
  }
  assert.equal((await handler(request(message, 0))).status, 400);
});
test("preserves a zero-delay redelivery and propagates failed work", async () => {
  const handle = callback => queue.createQueueHandler("__libfx_wkf_workflow_", callback)(request(message));
  const response = await handle(async () => ({ timeoutSeconds: 0 }));
  assert.equal(response.status, 202);
  assert.deepEqual(await response.json(), { timeoutSeconds: 0 });
  await assert.rejects(handle(async () => { throw new Error("retry"); }), /retry/);
});
test("libfx routes a wake to its agent and refuses an unstored input", () => {
  assert.equal(execFileSync(process.execPath, ["examples/wake.mjs"], { encoding: "utf8" }).trim(), "unknown message");
});
