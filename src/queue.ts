import { connect, rpc, type ConnectionOpts } from "@restatedev/restate-sdk-clients";
import type { World } from "libfx/durable-world";
import type { createDeliveryService } from "./service.js";

export const prefix = "__libfx_wkf_workflow_";
export const queueName = prefix + "session";

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function validateStore(store: string) {
  if (typeof store !== "string" || !store.trim()) throw new TypeError("Expected a non-empty store");
}

export function parseMessage(value: unknown, store: string) {
  if (!record(value) || !record(value.input)) throw new TypeError("Invalid wake envelope");
  const { type, messageId, sessionId, agent } = value.input;
  if (typeof type !== "string" || !["prompt", "steer", "cancel", "resume"].includes(type)
      || typeof messageId !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(messageId)
      || typeof sessionId !== "string" || !/^wrun_[A-Za-z0-9]{10,64}$/.test(sessionId)
      || typeof agent !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(agent)
      || value.input.store !== store || value.runId !== sessionId || value.requestId !== messageId) {
    throw new TypeError("Invalid wake identity or store");
  }
  return { runId: sessionId, requestId: messageId, input: { type, messageId, sessionId, agent, store } };
}

export type Message = ReturnType<typeof parseMessage>;
type DeliveryMeta = { messageId: string; attempt: number };
type QueueCallback = (message: unknown, meta: DeliveryMeta) => Promise<unknown>;
export type Wake = (request: Request) => Promise<Response>;

export function delayMs(seconds: unknown) {
  if (typeof seconds !== "number" || seconds < 0 || !Number.isSafeInteger(seconds * 1000)) {
    throw new TypeError("Invalid wake delay");
  }
  return seconds * 1000;
}

export function createQueueTransport(connection: ConnectionOpts, store: string, serviceName: string) {
  validateStore(store);
  const sender = connect(connection).serviceSendClient<ReturnType<typeof createDeliveryService>>({ name: serviceName });
  return {
    async queue(name: string, value: unknown, options: unknown = {}) {
      if (name !== queueName || !record(options)) throw new TypeError("Invalid libfx queue call");
      const message = parseMessage(value, store);
      const key = options.idempotencyKey;
      if (key !== undefined && typeof key !== "string") throw new TypeError("Invalid idempotency key");
      const result = await sender.deliver({ ...message, enqueuedAt: Date.now() }, rpc.sendOpts({
        ...(key === undefined ? {} : { idempotencyKey: JSON.stringify([store, key]) }),
        delay: delayMs(options.delaySeconds ?? 0),
      }));
      return { messageId: result.invocationId };
    },
    createQueueHandler(registeredPrefix: string, handler: QueueCallback) {
      if (registeredPrefix !== prefix) throw new TypeError("Unsupported queue prefix");
      return async (request) => {
        if (request.method !== "POST") return new Response(null, { status: 405 });
        let message: Message;
        let meta: DeliveryMeta;
        try {
          const body: unknown = await request.json();
          if (!record(body) || typeof body.messageId !== "string" || !body.messageId
              || typeof body.attempt !== "number" || !Number.isSafeInteger(body.attempt) || body.attempt < 1) {
            throw new TypeError("Invalid delivery metadata");
          }
          message = parseMessage(body.message, store);
          meta = { messageId: body.messageId, attempt: body.attempt };
        } catch {
          return new Response(null, { status: 400 });
        }
        const outcome: unknown = await handler(message, meta);
        if (outcome === undefined) return new Response(null, { status: 204 });
        if (!record(outcome)) throw new Error("Unexpected libfx wake outcome");
        delayMs(outcome.timeoutSeconds);
        return Response.json({ timeoutSeconds: outcome.timeoutSeconds }, { status: 202 });
      };
    },
  } satisfies Pick<World, "queue" | "createQueueHandler">;
}
