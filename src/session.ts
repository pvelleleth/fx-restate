import { object, handlers, rpc, TerminalError, type ObjectContext, type ObjectSharedContext } from "@restatedev/restate-sdk";
import { check, decodeEvent, fragmentLength, hash, isRecord, runIdOf, validateRef, type BlobRef, type StoredEvent } from "./event-codec.js";
import { parseMessage, validateStore, type Message } from "./queue.js";
import type { createDeliveryService } from "./service.js";

type ReadContext = ObjectContext | ObjectSharedContext;
interface Meta {
  version: number;
  seq: number;
  seqInBand: number;
  head: string | null;
  started: number | null;
  holder: string | null;
}
interface WakeReceipt {
  slot: number;
  messageId: string;
  agent: string;
  inputDigest: string;
}
const fail = (message: string, errorCode: number) => new TerminalError(message, { errorCode });
function validated<T>(fn: () => T): T {
  try { return fn(); } catch { throw fail("Invalid session storage request", 400); }
}
export function objectKey(store: string, runId: string) {
  return Buffer.from(JSON.stringify([store, runIdOf(runId)])).toString("base64url");
}
function identity(ctx: ReadContext, store: string) {
  return validated(() => {
    const parts: unknown = JSON.parse(Buffer.from(ctx.key, "base64url").toString());
    check(Array.isArray(parts) && parts[0] === store && ctx.key === objectKey(store, parts[1]), "Wrong store");
    return runIdOf(parts[1]);
  });
}
async function metadata(ctx: ReadContext) {
  const meta = await ctx.get<Meta>("meta");
  if (meta && meta.version !== 1) throw fail("Unsupported session schema", 409);
  return meta;
}
function partKey(ref: BlobRef, index: number) {
  return `blob/${ref.digest}/${ref.length}/${ref.size}/${index}`;
}
async function part(ctx: ReadContext, ref: BlobRef, index: number) {
  const value = await ctx.get<string>(partKey(ref, index));
  if (value === null) throw fail("Event fragment missing", 409);
  return value;
}
async function stored(ctx: ReadContext, slot: number) {
  const value = await ctx.get<StoredEvent>("event/" + slot);
  if (!value) throw fail("Committed event missing", 500);
  return value;
}
export function inputKey(input: Message["input"]) {
  return [input.sessionId, input.type, input.messageId].join(":");
}
function classify(bytes: Buffer, store: string, runId: string) {
  const event = decodeEvent(bytes);
  if (event.eventType !== "step_created") return { event };
  const entry: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(event.eventData.input));
  check(isRecord(entry) && typeof entry.k === "string", "Invalid fx.log entry");
  if (entry.k === "input") {
    const { type, messageId, agent } = entry;
    const message = parseMessage({ runId, requestId: messageId, input: { type, messageId, agent, sessionId: runId, store } }, store);
    check(entry.key === type + ":" + messageId, "Invalid input key");
    return { event, message, inputDigest: hash(event.eventData.input) };
  }
  if (["record", "lease", "release"].includes(entry.k)) {
    const predecessor = entry.a ?? null;
    check(predecessor === null || typeof predecessor === "string", "Invalid chain predecessor");
    if (entry.k === "lease" || entry.k === "release") check(typeof entry.holder === "string" && entry.holder.length > 0, "Invalid lease holder");
    const holder = typeof entry.holder === "string" ? entry.holder : undefined;
    return { event, predecessor, newHolder: entry.k === "lease" ? holder : undefined,
      releaseHolder: entry.k === "release" ? holder : undefined, recordKey: entry.k === "record" && typeof entry.key === "string" ? entry.key : undefined,
      inputDigest: hash(event.eventData.input) };
  }
  if (entry.k === "checkpoint") {
    if (entry.through === null && entry.lease === undefined) return { event, seed: true };
    check(typeof entry.through === "string" && isRecord(entry.lease) && typeof entry.lease.holder === "string", "Invalid worker checkpoint");
    return { event, checkpointHolder: entry.lease.holder };
  }
  check(["failed", "ended", "stopped"].includes(entry.k), "Unsupported fx.log entry kind");
  return { event };
}

export function createSessionService(name: string, store: string, deliveryName: string) {
  validateStore(store);
  check(Boolean(name?.trim()) && Boolean(deliveryName?.trim()), "Expected stable session and delivery service names");
  return object({
    name,
    options: { state: { preload: false } },
    handlers: {
      async stage(ctx: ObjectContext, req: { blob: BlobRef; index: number; data: string }) {
        identity(ctx, store);
        await metadata(ctx);
        validated(() => {
          const length = fragmentLength(req.blob, req.index);
          check(typeof req.data === "string" && req.data.length === 4 * Math.ceil(length / 3), "Invalid fragment size");
          const bytes = Buffer.from(req.data, "base64");
          check(bytes.length === length && bytes.toString("base64") === req.data, "Invalid fragment");
        });
        const key = partKey(req.blob, req.index);
        const prev = await ctx.get<string>(key);
        if (prev !== null && prev !== req.data) throw fail("Conflicting immutable fragment", 409);
        if (prev === null) ctx.set(key, req.data);
      },
      async append(ctx: ObjectContext, req: { blob: BlobRef; inBand?: boolean; expectedSeqInBand?: number }) {
        const runId = identity(ctx, store);
        validated(() => {
          validateRef(req.blob);
          check(req.inBand === undefined || typeof req.inBand === "boolean", "Invalid fence mode");
          check(!req.inBand || (Number.isSafeInteger(req.expectedSeqInBand) && Number(req.expectedSeqInBand) >= 0), "Expected fence");
        });
        const bytes = Buffer.concat(await readBlob(ctx, req.blob));
        if (hash(bytes) !== req.blob.digest) throw fail("Event digest mismatch", 400);
        const entry = validated(() => classify(bytes, store, runId));
        const { event, message, predecessor, recordKey } = entry;
        let meta = await metadata(ctx);
        if (event.eventType === "run_created") {
          if (meta) throw fail("Run already exists", 409);
          meta = { version: 1, seq: 0, seqInBand: 0, head: null, started: null, holder: null };
        } else if (!meta) throw fail("Run not found", 404);

        const operation = event.eventType === "step_created" ? "operation/" + event.correlationId : undefined;
        const old = operation ? await ctx.get<{ digest: string; slot: number }>(operation) : null;
        if (old) {
          if (old.digest !== req.blob.digest) throw fail("Conflicting correlation ID", 409);
          return { event: await stored(ctx, old.slot), allocated: 0 };
        }
        if (req.inBand && req.expectedSeqInBand !== meta.seqInBand) return { superseded: meta.seqInBand };
        if (event.eventType === "run_started" && meta.started !== null) return { event: await stored(ctx, meta.started), allocated: 0 };
        const recordIndex = recordKey === undefined ? undefined : "record/" + hash(Buffer.from(JSON.stringify([predecessor, recordKey])));
        if (recordIndex) {
          const previous = await ctx.get<{ slot: number; digest: string }>(recordIndex);
          if (previous) {
            if (previous.digest !== entry.inputDigest) throw fail("Conflicting record retry", 409);
            if (operation) ctx.set(operation, { slot: previous.slot, digest: req.blob.digest });
            return { event: await stored(ctx, previous.slot), allocated: 0 };
          }
        }
        if (predecessor !== undefined && predecessor !== meta.head) return { staleHead: true };
        if (entry.checkpointHolder !== undefined && entry.checkpointHolder !== meta.holder) return { staleHead: true };
        if (entry.seed && meta.head !== null) return { staleHead: true };
        if (entry.releaseHolder !== undefined && entry.releaseHolder !== meta.holder) return { staleHead: true };
        const wakeKey = message ? "wake/" + inputKey(message.input) : undefined;
        if (wakeKey && message) {
          const receipt = await ctx.get<WakeReceipt>(wakeKey);
          if (receipt) {
            const prior = await stored(ctx, receipt.slot);
            if (entry.inputDigest !== receipt.inputDigest) throw fail("Conflicting logical input", 409);
            if (operation) ctx.set(operation, { slot: prior.slot, digest: req.blob.digest });
            return { event: prior, allocated: 0 };
          }
          if (message.input.type === "prompt" || message.input.type === "steer") {
            const other = message.input.type === "prompt" ? "steer" : "prompt";
            if (await ctx.get("wake/" + inputKey({ ...message.input, type: other }))) throw fail("Conflicting input type", 409);
          }
        }

        // Finish validation before publishing. The journal owns both publication
        // and the send, even if the ingress caller or endpoint disappears.
        const slot = meta.seq + 1;
        const item = { slot, createdAt: await ctx.date.now(), blob: req.blob };
        ctx.set("event/" + slot, item);
        if (operation) ctx.set(operation, { slot, digest: req.blob.digest });
        if (recordIndex) ctx.set(recordIndex, { slot, digest: entry.inputDigest });
        ctx.set("meta", { ...meta, seq: slot,
          seqInBand: meta.seqInBand + Number(event.eventType === "run_created" || req.inBand === true),
          started: event.eventType === "run_started" ? slot : meta.started,
          holder: entry.releaseHolder !== undefined ? null : entry.newHolder ?? meta.holder,
          head: predecessor === undefined ? meta.head : String(slot),
        });
        if (message && wakeKey) {
          const sender = ctx.serviceSendClient<ReturnType<typeof createDeliveryService>>({ name: deliveryName });
          const receipt = sender.deliver({ ...message, enqueuedAt: item.createdAt }, rpc.sendOpts({ idempotencyKey: JSON.stringify([store, inputKey(message.input)]) }));
          ctx.set(wakeKey, { slot, messageId: await receipt.invocationId, agent: message.input.agent, inputDigest: entry.inputDigest });
        }
        return { event: item, allocated: 1 };
      },
      // A submitting client may have observed the input while its append was
      // awaiting the send ID. Serialize receipt lookup behind that append.
      async receipt(ctx: ObjectContext, input: Message) {
        const runId = identity(ctx, store);
        const message = validated(() => parseMessage(input, store));
        if (message.runId !== runId) throw fail("Wrong session", 400);
        await metadata(ctx);
        const value = await ctx.get<WakeReceipt>("wake/" + inputKey(message.input));
        if (!value || value.agent !== message.input.agent) throw fail("Stored wake not found", 404);
        return { messageId: value.messageId };
      },
      page: handlers.object.shared(async (ctx: ObjectSharedContext, req: { before?: number; limit: number }) => {
        identity(ctx, store);
        const meta = await metadata(ctx);
        if (!meta) throw fail("Run not found", 404);
        validated(() => check(Number.isSafeInteger(req.limit) && req.limit > 0 && req.limit <= 100 &&
          (req.before === undefined || (Number.isSafeInteger(req.before) && req.before >= 1 && req.before <= meta.seq)), "Invalid page"));
        const top = req.before === undefined ? meta.seq : req.before - 1;
        const data: StoredEvent[] = [];
        for (let slot = top; slot > 0 && data.length < req.limit; slot--) data.push(await stored(ctx, slot));
        return { data, hasMore: top > req.limit, snapshot: { seq: meta.seq, seqInBand: meta.seqInBand } };
      }),
      fragment: handlers.object.shared(async (ctx: ObjectSharedContext, req: { slot: number; index: number }) => {
        identity(ctx, store);
        await metadata(ctx);
        validated(() => check(Number.isSafeInteger(req.slot) && req.slot > 0, "Invalid slot"));
        const item = await stored(ctx, req.slot);
        validated(() => fragmentLength(item.blob, req.index));
        return part(ctx, item.blob, req.index);
      }),
    },
  });
}

async function readBlob(ctx: ReadContext, blob: BlobRef) {
  const chunks: Buffer[] = [];
  for (let i = 0; i < Math.ceil(blob.length / blob.size); i++) {
    chunks.push(Buffer.from(await part(ctx, blob, i), "base64"));
  }
  return chunks;
}
