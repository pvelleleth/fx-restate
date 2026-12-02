import { connect, type ConnectionOpts } from "@restatedev/restate-sdk-clients";
import type { World } from "libfx/durable-world";
import { check, decodeEvent, encodeEvent, hash, isRecord, maxFragmentBytes, runIdOf, slotId, type StoredEvent } from "./event-codec.js";
import { createQueueTransport, parseMessage, queueName, validateStore } from "./queue.js";
import { inputKey, objectKey, type createSessionService } from "./session.js";
import { observe, type MetricsOptions } from "./metrics.js";

export interface EventStoreOptions extends MetricsOptions {
  store: string;
  sessionName: string;
  deliveryName: string;
  fragmentBytes?: number;
}

export function createEventStore(connection: ConnectionOpts, options: EventStoreOptions) {
  const { store, sessionName, deliveryName, fragmentBytes = maxFragmentBytes } = options;
  validateStore(store);
  check(Boolean(sessionName?.trim()) && Boolean(deliveryName?.trim()), "Expected stable session and delivery service names");
  check(Number.isSafeInteger(fragmentBytes) && fragmentBytes > 0 && fragmentBytes <= maxFragmentBytes, "Invalid fragment size");
  const ingress = connect(connection);
  const session = (runId: string) => ingress.objectClient<ReturnType<typeof createSessionService>>(
    { name: sessionName }, objectKey(store, runId),
  );
  const transport = createQueueTransport(connection, store, deliveryName);

  async function materialize(runId: string, item: StoredEvent, local?: Buffer) {
    let bytes = local;
    if (!bytes) {
      const chunks: Buffer[] = [];
      const client = session(runId);
      for (let i = 0; i < Math.ceil(item.blob.length / item.blob.size); i++) {
        chunks.push(Buffer.from(await client.fragment({ slot: item.slot, index: i }), "base64"));
      }
      bytes = Buffer.concat(chunks);
    }
    check(bytes.length === item.blob.length && hash(bytes) === item.blob.digest, "Committed event integrity check failed");
    return { ...decodeEvent(bytes), runId, eventId: slotId(item.slot), createdAt: new Date(item.createdAt) };
  }

  return {
    ...transport,
    async queue(name: string, value: unknown, opts: unknown = {}) {
      check(isRecord(opts) && name === queueName, "Invalid libfx queue call");
      const message = parseMessage(value, store);
      if (opts.idempotencyKey === inputKey(message.input)) {
        check(opts.delaySeconds === undefined || opts.delaySeconds === 0, "Queue-provided leases are unsupported by event storage");
        return session(message.runId).receipt(message);
      }
      return transport.queue(name, message, opts);
    },
    events: {
      async create(runId: string, value: unknown, params: unknown = {}) {
        const client = session(runId);
        check(isRecord(params) && (params.inBand === undefined || typeof params.inBand === "boolean"), "Invalid create options");
        const expected = params.expectedSeqInBand;
        if (params.inBand && !(typeof expected === "number" && Number.isSafeInteger(expected) && expected >= 0)) {
          throw Object.assign(new Error("Missing or invalid expected in-band sequence"), { name: "WorkflowWorldError", status: 400 });
        }
        const startTime = options.metrics ? performance.now() : 0;
        const bytes = encodeEvent(value);
        const blob = { digest: hash(bytes), length: bytes.length, size: fragmentBytes };
        for (let start = 0; start < bytes.length; start += fragmentBytes) {
          await client.stage({ blob, index: start / fragmentBytes, data: bytes.subarray(start, start + fragmentBytes).toString("base64") });
        }
        const result = await client.append({ blob, inBand: params.inBand === true,
          expectedSeqInBand: typeof expected === "number" ? expected : undefined });
        if (result.superseded !== undefined) {
          throw Object.assign(new Error("In-band writer superseded"), { name: "InBandSupersededError",
            code: "in-band-superseded", status: 412, seqInBand: result.superseded });
        }
        if (!result.event) throw Object.assign(new Error("Another worker continued this session"), { code: "FX_FENCED", status: 412 });
        const item = result.event;
        const event = await materialize(runId, item, item.blob.digest === blob.digest ? bytes : undefined);
        if (options.metrics) {
          observe(options.metrics, "append_latency_ms", performance.now() - startTime);
          observe(options.metrics, "event_payload_bytes", bytes.length);
        }
        return { event, allocated: result.allocated };
      },
      async list(params: unknown) {
        check(isRecord(params), "Invalid list request");
        const runId = runIdOf(params.runId);
        const pagination = params.pagination ?? {};
        check(isRecord(pagination) && (pagination.sortOrder === undefined || pagination.sortOrder === "desc")
          && (params.resolveData === undefined || params.resolveData === "all"), "Unsupported list options");
        const limit = pagination.limit ?? 100;
        const cursor = pagination.cursor;
        check(typeof limit === "number" && Number.isSafeInteger(limit) && limit >= 1 && limit <= 100, "Invalid page limit");
        check(cursor === undefined || (typeof cursor === "string" && /^eid:evnt_\d{26}$/.test(cursor)), "Invalid event cursor");
        const page = await session(runId).page({ before: typeof cursor === "string" ? Number(cursor.slice(9)) : undefined, limit });
        const data = [];
        for (const item of page.data) data.push(await materialize(runId, item));
        return { data, hasMore: page.hasMore, cursor: page.hasMore ? "eid:" + data.at(-1)?.eventId : null, snapshot: page.snapshot };
      },
    },
  } satisfies Pick<World, "events" | "queue" | "createQueueHandler">;
}
