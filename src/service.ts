import { service, TerminalError, type Context } from "@restatedev/restate-sdk";
import { delayMs, parseMessage, validateStore, type Message, type Wake } from "./queue.js";
import { observe, type MetricsOptions } from "./metrics.js";

export function createDeliveryService(name: string, store: string, wake: Wake, { metrics }: MetricsOptions = {}) {
  validateStore(store);
  return service({
    name,
    handlers: {
      async deliver(ctx: Context, value: Message & { enqueuedAt?: number }) {
        let message: Message;
        try {
          message = parseMessage(value, store);
        } catch {
          throw new TerminalError("Invalid wake identity or store", { errorCode: 400 });
        }
        const messageId = ctx.request().id;
        for (let attempt = 1; ; attempt++) {
          const delay = await ctx.run("deliver wake", async () => {
            observe(metrics, "delivery_attempts", 1);
            if (metrics && typeof value.enqueuedAt === "number" && Number.isSafeInteger(value.enqueuedAt) && value.enqueuedAt >= 0) {
              observe(metrics, "queue_age_ms", Math.max(0, Date.now() - value.enqueuedAt));
            }
            const request = new Request("http://libfx.internal/wake", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ message, messageId, attempt }),
            });
            let response: Response;
            try {
              response = await wake(request);
            } catch {
              // Upstream exceptions can include user content. Restate logs retry errors.
              throw new Error("libfx wake failed");
            }
            if (response.status === 204) return null;
            if (response.status === 400) throw new TerminalError("Rejected wake envelope", { errorCode: 400 });
            if (response.status !== 202) throw new Error("Wake handler unavailable");
            const body: unknown = await response.json();
            if (!body || typeof body !== "object" || !("timeoutSeconds" in body)) throw new Error("Invalid wake response");
            return delayMs(body.timeoutSeconds);
          });
          if (delay === null) return;
          await ctx.sleep(delay);
        }
      },
    },
  });
}
