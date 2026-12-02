import { object, handlers, TerminalError, type ObjectContext, type ObjectSharedContext } from "@restatedev/restate-sdk";
import { check, hash, maxFragmentBytes, runIdOf } from "./event-codec.js";
import { validateStore } from "./queue.js";

export function streamKey(store: string, runId: string, name: string) {
  check(typeof name === "string" && name.length > 0, "Invalid stream name");
  return Buffer.from(JSON.stringify([store, runIdOf(runId), name])).toString("base64url");
}

interface Meta { version: number; length: number; batches: number; done: boolean }
interface Batch { id: string; start: number; end: number }
interface Upload { chunk: number; part: number; committed: boolean }
interface Piece { data: string; last: boolean; digest: string }
interface Stage { id: string; chunk: number; part: number; data: string; last: boolean }

function requireValue(ok: unknown, message: string, errorCode = 400): asserts ok {
  if (!ok) throw new TerminalError(message, { errorCode });
}
const natural = (v: number) => Number.isSafeInteger(v) && v >= 0;
const batchId = (v: string) => typeof v === "string" && /^[a-f0-9-]{36}$/.test(v);
const pieceKey = (id: string, chunk: number, part: number) => `piece/${id}/${chunk}/${part}`;

async function metadata(ctx: ObjectContext | ObjectSharedContext, store: string): Promise<Meta> {
  try {
    const [tenant, runId, name] = JSON.parse(Buffer.from(ctx.key, "base64url").toString());
    check(tenant === store && streamKey(store, runId, name) === ctx.key, "Wrong stream key");
  } catch {
    throw new TerminalError("Invalid stream identity", { errorCode: 400 });
  }
  const meta = await ctx.get<Meta>("meta");
  requireValue(!meta || meta.version === 1, "Unknown stream schema", 409);
  return meta ?? { version: 1, batches: 0, length: 0, done: false };
}

export function createStreamService(name: string, store: string) {
  validateStore(store);
  check(Boolean(name?.trim()), "Expected a stream service name");
  return object({
    name, options: { state: { preload: false } },
    handlers: {
      async stage(ctx: ObjectContext, req: Stage) {
        const meta = await metadata(ctx, store);
        requireValue(batchId(req?.id) && natural(req.chunk) && natural(req.part) && typeof req.last === "boolean"
          && typeof req.data === "string" && req.data.length <= 4 * Math.ceil(maxFragmentBytes / 3), "Invalid stream fragment");
        const bytes = Buffer.from(req.data, "base64");
        requireValue(bytes.length <= maxFragmentBytes && (bytes.length > 0 || req.last) && bytes.toString("base64") === req.data, "Invalid fragment bytes");
        const key = pieceKey(req.id, req.chunk, req.part);
        const upload = await ctx.get<Upload>("upload/" + req.id) ?? { chunk: 0, part: 0, committed: false };
        if (req.chunk < upload.chunk || (req.chunk === upload.chunk && req.part < upload.part)) {
          const existing = await ctx.get<Piece>(key);
          requireValue(existing && existing.last === req.last && existing.data === req.data, "Conflicting fragment retry", 409);
          return;
        }
        requireValue(!meta.done && !upload.committed, "Stream or batch is closed", 409);
        requireValue(req.chunk === upload.chunk && req.part === upload.part, "Nonconsecutive stream fragment", 409);
        ctx.set(key, { last: req.last, data: req.data, digest: hash(bytes) } satisfies Piece);
        ctx.set("upload/" + req.id, { chunk: req.last ? req.chunk + 1 : req.chunk, part: req.last ? 0 : req.part + 1, committed: false });
      },
      async commit(ctx: ObjectContext, req: { id: string; count: number }) {
        const meta = await metadata(ctx, store);
        requireValue(batchId(req?.id) && natural(req.count) && req.count > 0, "Invalid stream batch");
        const upload = await ctx.get<Upload>("upload/" + req.id);
        requireValue(upload && upload.chunk === req.count && upload.part === 0, "Incomplete stream batch", 409);
        if (upload.committed) return;
        requireValue(!meta.done, "Stream is closed", 409);
        const end = meta.length + req.count;
        requireValue(Number.isSafeInteger(end), "Stream is full", 409);
        // One immutable range publishes the whole batch regardless of its size.
        ctx.set("batch/" + meta.batches, { id: req.id, start: meta.length, end } satisfies Batch);
        ctx.set("upload/" + req.id, { ...upload, committed: true });
        ctx.set("meta", { ...meta, batches: meta.batches + 1, length: end });
      },
      async close(ctx: ObjectContext) {
        const meta = await metadata(ctx, store);
        if (!meta.done) ctx.set("meta", { ...meta, done: true });
      },
      info: handlers.object.shared(async (ctx: ObjectSharedContext) => {
        const meta = await metadata(ctx, store);
        return { tailIndex: meta.length - 1, done: meta.done };
      }),
      locate: handlers.object.shared(async (ctx: ObjectSharedContext, index: number) => {
        requireValue(natural(index), "Invalid chunk index");
        const meta = await metadata(ctx, store);
        let low = 0, high = meta.batches - 1;
        while (index < meta.length && low <= high) {
          const ordinal = low + Math.floor((high - low) / 2);
          const batch = await ctx.get<Batch>("batch/" + ordinal);
          requireValue(batch, "Missing committed batch", 500);
          if (index < batch.start) high = ordinal - 1;
          else if (index >= batch.end) low = ordinal + 1;
          else return { ordinal, end: batch.end, length: meta.length, done: meta.done };
        }
        requireValue(index >= meta.length, "Missing committed chunk", 500);
        return { ordinal: null, end: meta.length, length: meta.length, done: meta.done };
      }),
      fragment: handlers.object.shared(async (ctx: ObjectSharedContext, req: { ordinal: number; index: number; part: number }) => {
        const meta = await metadata(ctx, store);
        requireValue(natural(req?.ordinal) && req.ordinal < meta.batches && natural(req.index) && natural(req.part), "Invalid stream position");
        const batch = await ctx.get<Batch>("batch/" + req.ordinal);
        requireValue(batch && req.index >= batch.start && req.index < batch.end, "Chunk outside batch");
        const piece = await ctx.get<Piece>(pieceKey(batch.id, req.index - batch.start, req.part));
        requireValue(piece, "Stream fragment missing", 404);
        return piece;
      }),
    },
  });
}
