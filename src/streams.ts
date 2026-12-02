import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { connect, rpc, type ConnectionOpts } from "@restatedev/restate-sdk-clients";
import type { World } from "libfx/durable-world";
import { check, hash, maxFragmentBytes } from "./event-codec.js";
import { createEventStore, type EventStoreOptions } from "./events.js";
import { streamKey, type createStreamService } from "./stream-service.js";
import { observe } from "./metrics.js";

export interface RestateWorldOptions extends EventStoreOptions { streamName: string }

export function createRestateWorld(connection: ConnectionOpts, options: RestateWorldOptions) {
  const events = createEventStore(connection, options);
  check(Boolean(options.streamName?.trim()), "Expected a stream service name");
  const { store, streamName, fragmentBytes = maxFragmentBytes } = options;
  const ingress = connect({ retry: true, ...connection });
  const clientFor = (key: string) => ingress.objectClient<ReturnType<typeof createStreamService>>({ name: streamName }, key);
  type Client = ReturnType<typeof clientFor>;
  const shutdown = new AbortController();
  const writes = new Map<string, Promise<void>>();
  function sequence(key: string, action: () => Promise<void>) {
    shutdown.signal.throwIfAborted();
    const pending = (writes.get(key) ?? Promise.resolve()).then(action);
    const tail = pending.catch(() => {});
    writes.set(key, tail);
    void tail.then(() => { if (writes.get(key) === tail) writes.delete(key); });
    return pending;
  }
  function readOpts<I, O>(signal = shutdown.signal) {
    return rpc.opts<I, O>({ signal, idempotencyKey: randomUUID() });
  }
  async function chunk(client: Client, ordinal: number, index: number, signal?: AbortSignal) {
    const parts: Buffer[] = [];
    for (let part = 0; ; part++) {
      const piece = await client.fragment({ ordinal, index, part }, readOpts(signal));
      const bytes = Buffer.from(piece.data, "base64");
      check(hash(bytes) === piece.digest, "Stream fragment integrity check failed");
      parts.push(bytes);
      if (piece.last) return parts.length === 1 ? bytes : Buffer.concat(parts);
    }
  }
  async function writeMulti(runId: string, name: string, values: readonly (Uint8Array | string)[]) {
    const key = streamKey(store, runId, name);
    const chunks = values.map(value => {
      check(typeof value === "string" || value instanceof Uint8Array, "Invalid stream chunk");
      return typeof value === "string" ? Buffer.from(value, "utf8") : Buffer.from(value);
    });
    return sequence(key, async () => {
      if (!chunks.length) return;
      const client = clientFor(key);
      const id = randomUUID();
      for (const [chunk, bytes] of chunks.entries()) {
        const count = Math.max(1, Math.ceil(bytes.length / fragmentBytes));
        for (let part = 0; part < count; part++) {
          const data = bytes.subarray(part * fragmentBytes, (part + 1) * fragmentBytes).toString("base64");
          await client.stage({ id, chunk, part, last: part + 1 === count, data },
            rpc.opts({ idempotencyKey: `${id}/${chunk}/${part}` }));
        }
      }
      await client.commit({ id, count: chunks.length }, rpc.opts({ idempotencyKey: id }));
      if (options.metrics) observe(options.metrics, "stream_payload_bytes", chunks.reduce((sum, b) => sum + b.length, 0));
    });
  }
  const streams = {
    writeMulti,
    write(runId: string, name: string, value: string | Uint8Array) { return writeMulti(runId, name, [value]); },
    async close(runId: string, name: string) {
      const key = streamKey(store, runId, name);
      return sequence(key, async () => { await clientFor(key).close(rpc.opts({ idempotencyKey: randomUUID() })); });
    },
    async getInfo(runId: string, name: string) {
      return clientFor(streamKey(store, runId, name)).info(readOpts());
    },
    async getChunks(runId: string, name: string, opts: { cursor?: string; limit?: number } = {}) {
      const client = clientFor(streamKey(store, runId, name));
      const limit = opts.limit ?? 100;
      check(Number.isSafeInteger(limit) && limit > 0 && limit <= 1000, "Invalid stream page limit");
      check(opts.cursor === undefined || /^v1:(0|[1-9]\d*)$/.test(opts.cursor), "Invalid stream cursor");
      let index = opts.cursor === undefined ? 0 : Number(opts.cursor.slice(3));
      check(Number.isSafeInteger(index), "Invalid stream cursor");
      let range = await client.locate(index, readOpts());
      const { length, done } = range;
      const data = [];
      while (index < length && data.length < limit) {
        if (index >= range.end) range = await client.locate(index, readOpts());
        check(range.ordinal !== null, "Missing committed batch");
        data.push({ index, data: await chunk(client, range.ordinal, index) });
        index++;
      }
      return { data, hasMore: index < length, cursor: index < length ? "v1:" + index : null, done };
    },
    async get(runId: string, name: string, startIndex = 0) {
      check(Number.isSafeInteger(startIndex), "Invalid stream start index");
      shutdown.signal.throwIfAborted();
      const client = clientFor(streamKey(store, runId, name));
      let index = startIndex;
      if (index < 0) index = Math.max(0, (await client.info(readOpts())).tailIndex + 1 + index);
      const reader = new AbortController();
      const signal = AbortSignal.any([reader.signal, shutdown.signal]);
      let range: Awaited<ReturnType<Client["locate"]>> | undefined;
      let onShutdown: () => void;
      const cleanup = () => shutdown.signal.removeEventListener("abort", onShutdown);
      return new ReadableStream<Uint8Array>({
        start(controller) {
          onShutdown = () => controller.error(shutdown.signal.reason);
          if (shutdown.signal.aborted) onShutdown();
          else shutdown.signal.addEventListener("abort", onShutdown, { once: true });
        },
        async pull(controller) {
          try {
            for (let delay = 100; ; delay = Math.min(delay * 2, 1000)) {
              signal.throwIfAborted();
              if (!range || index >= range.end) {
                observe(options.metrics, "stream_polls", 1);
                range = await client.locate(index, readOpts(signal));
                observe(options.metrics, "stream_lag_chunks", Math.max(0, range.length - index));
              }
              if (range.ordinal !== null) {
                const value = await chunk(client, range.ordinal, index, signal);
                signal.throwIfAborted();
                controller.enqueue(value);
                index++;
                if (range.done && index === range.length) {
                  cleanup();
                  controller.close();
                }
                return;
              }
              if (range.done) { cleanup(); controller.close(); return; }
              await sleep(delay, undefined, { signal });
            }
          } catch (error) {
            cleanup();
            if (!signal.aborted) controller.error(error);
          }
        },
        cancel() { cleanup(); reader.abort(); },
      }, { highWaterMark: 0 });
    },
  };
  return {
    ...events, streams,
    async close() {
      shutdown.abort(new Error("Restate World closed"));
      await Promise.all(writes.values());
    },
  } satisfies World;
}
