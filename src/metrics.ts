export type AdapterMetricName = "delivery_attempts" | "queue_age_ms" | "append_latency_ms"
  | "stream_lag_chunks" | "stream_polls" | "event_payload_bytes" | "stream_payload_bytes";
export interface AdapterMetric { readonly name: AdapterMetricName; readonly value: number }
export type MetricsSink = (sample: AdapterMetric) => void | Promise<void>;
export interface MetricsOptions { metrics?: MetricsSink }

// Never await a sink on the adapter's critical path or surface its errors to Restate.
export function observe(sink: MetricsSink | undefined, name: AdapterMetricName, value: number) {
  if (!sink) return;
  try {
    const pending = sink({ name, value });
    if (pending) void Promise.resolve(pending).catch(() => {});
  } catch { /* best effort */ }
}
