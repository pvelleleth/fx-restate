import assert from "node:assert/strict";
import test from "node:test";
import { randomBytes, randomUUID } from "node:crypto";
import { RestateContainer, RestateTestEnvironment } from "@restatedev/restate-sdk-testcontainers";
import { connect } from "@restatedev/restate-sdk-clients";
import { createRestateWorld, createStreamService } from "../../dist/index.js";
import { streamKey } from "../../dist/stream-service.js";

const run = "wrun_1234567890";
const config = { store: "alpha", streamName: "StreamTests", sessionName: "Sessions", deliveryName: "Delivery" };
const strings = page => page.data.map(({ data }) => data.toString());
async function collect(stream) {
  const chunks = [];
  for await (const bytes of stream) chunks.push(Buffer.from(bytes).toString());
  return chunks;
}

test("durable streams on Restate", { timeout: 120000 }, async t => {
  const service = createStreamService(config.streamName, config.store);
  const env = await RestateTestEnvironment.start({ services: [service],
    container: () => new RestateContainer("1.7.9").alwaysReplay(), alwaysReplay: true });
  t.after(() => env.stop());
  const connection = { url: env.baseUrl() };
  const a = createRestateWorld(connection, config);
  const b = createRestateWorld(connection, config);
  t.after(() => Promise.all([a.close(), b.close()]));
  const raw = name => connect(connection).objectClient(service, streamKey(config.store, run, name));

  await t.test("live reads, cursor pagination, offsets and replay after close", async () => {
    const name = "ui";
    assert.deepEqual(await b.streams.getInfo(run, name), { done: false, tailIndex: -1 });
    const reader = (await b.streams.get(run, name, 1)).getReader();
    const waiting = reader.read();
    await a.streams.writeMulti(run, name, ["zero", "一", "", "three"]);
    assert.equal((await waiting).value.toString(), "一");
    await reader.cancel();
    const page = await b.streams.getChunks(run, name, { limit: 2 });
    assert.deepEqual(strings(page), ["zero", "一"]);
    assert.equal(page.done, false);
    assert.equal(page.hasMore, true);
    const negative = await b.streams.get(run, name, -1);
    // Capture the negative offset at open, before writing another chunk.
    await Promise.all([a.streams.write(run, name, "four"), a.streams.close(run, name)]);
    const next = await b.streams.getChunks(run, name, { cursor: page.cursor });
    assert.deepEqual(strings(next), ["", "three", "four"]);
    assert.deepEqual(next.data.map(c => c.index), [2, 3, 4]);
    assert.equal(next.done, true);
    assert.equal(next.hasMore, false);
    assert.equal(next.cursor, null);
    assert.deepEqual(await collect(negative), ["three", "four"]);
    assert.deepEqual(await collect(await b.streams.get(run, name, 2)), ["", "three", "four"]);
    assert.deepEqual(await collect(await b.streams.get(run, name, 99)), []);
    assert.deepEqual(await collect(await b.streams.get(run, name, -100)), ["zero", "一", "", "three", "four"]);
    await b.streams.close(run, name);
    await assert.rejects(a.streams.write(run, name, "late"), { status: 409 });
  });

  await t.test("concurrent batches publish contiguous groups, including identical writes", async () => {
    const name = "groups";
    const groups = [["a0", "a1", "a2"], ["b0", "b1", "b2"]];
    await Promise.all([a.streams.writeMulti(run, name, groups[0]), b.streams.writeMulti(run, name, groups[1])]);
    const observed = strings(await a.streams.getChunks(run, name));
    assert.deepEqual(observed, (observed[0] === "a0" ? groups : groups.toReversed()).flat());
    await Promise.all([a.streams.write(run, name, "same"), a.streams.write(run, name, "same")]);
    assert.deepEqual((await b.streams.getInfo(run, name)), { tailIndex: 7, done: false });
  });

  await t.test("only committed batches survive the close race", async () => {
    for (const outcome of ["commit-first", "close-first", "concurrent"]) {
      const name = "race-" + outcome;
      const client = raw(name);
      const id = randomUUID();
      const stage = (chunk, s) => client.stage({ id, chunk, part: 0, last: true, data: Buffer.from(s).toString("base64") });
      await stage(0, "first");
      await assert.rejects(client.commit({ id, count: 2 }), { status: 409 });
      assert.deepEqual(strings(await a.streams.getChunks(run, name)), []);
      await stage(1, "second");
      const commit = () => client.commit({ id, count: 2 });
      const close = () => b.streams.close(run, name);
      let visible;
      if (outcome === "commit-first") {
        await commit();
        await close();
        visible = true;
      } else if (outcome === "close-first") {
        await close();
        await assert.rejects(commit(), { status: 409 });
        visible = false;
      } else {
        const [batch, closed] = await Promise.allSettled([commit(), close()]);
        assert.equal(closed.status, "fulfilled");
        visible = batch.status === "fulfilled";
        if (!visible) assert.equal(batch.reason.status, 409);
      }
      if (visible) await commit(); // Lost commit acknowledgement after EOF.
      const page = await a.streams.getChunks(run, name);
      assert.deepEqual(strings(page), visible ? ["first", "second"] : []);
      assert.equal(page.done, true);
      assert.deepEqual(await a.streams.getInfo(run, name), { done: true, tailIndex: visible ? 1 : -1 });
    }
  });

  await t.test("multi-fragment binary and empty chunks keep boundaries and exact bytes", async () => {
    const name = "image";
    const bytes = randomBytes(1024 * 1024 + 33);
    const view = bytes.subarray(9, bytes.length - 9);
    const expected = Buffer.from(view);
    const write = a.streams.writeMulti(run, name, [view, new Uint8Array(0)]);
    bytes.fill(0);
    await write;
    await a.streams.close(run, name);
    const first = await b.streams.getChunks(run, name, { limit: 1 });
    assert.deepEqual(first.data, [{ index: 0, data: expected }]);
    assert.equal(first.hasMore, true);
    assert.equal(first.done, true);
    assert.deepEqual((await b.streams.getChunks(run, name, { cursor: first.cursor })).data, [{ index: 1, data: Buffer.alloc(0) }]);
    const reader = (await b.streams.get(run, name)).getReader();
    assert.deepEqual((await reader.read()).value, expected);
    assert.deepEqual((await reader.read()).value, Buffer.alloc(0));
    assert.equal((await reader.read()).done, true);
    assert.equal((await b.streams.getInfo("wrun_9876543210", name)).tailIndex, -1);
  });

  await t.test("cancelling a pending poll and closing the client leave the stream writable", async () => {
    const name = "idle";
    const local = createRestateWorld(connection, config);
    const reader = (await local.streams.get(run, name)).getReader();
    const pending = reader.read();
    await reader.cancel();
    assert.equal((await pending).done, true);
    const another = (await local.streams.get(run, name)).getReader();
    const aborted = assert.rejects(another.read(), /World closed/);
    await local.close();
    await aborted;
    await b.streams.write(run, name, "still open");
    assert.deepEqual(strings(await a.streams.getChunks(run, name)), ["still open"]);
  });
});
