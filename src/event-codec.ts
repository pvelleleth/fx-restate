import { createHash } from "node:crypto";

export const maxFragmentBytes = 256 * 1024;
export const isRecord = (v: unknown): v is Record<string, unknown> =>
  typeof v === "object" && v !== null && !Array.isArray(v);

export function check(condition: unknown, message: string): asserts condition {
  if (!condition) throw new TypeError(message);
}
export function runIdOf(value: unknown): string {
  check(typeof value === "string" && /^wrun_[A-Za-z0-9]{10,64}$/.test(value), "Invalid run ID");
  return value;
}
export function hash(bytes: Uint8Array) {
  return createHash("sha256").update(bytes).digest("hex");
}
export interface BlobRef {
  digest: string;
  length: number;
  size: number;
}
export function validateRef(ref: BlobRef) {
  check(ref && typeof ref.digest === "string" && /^[a-f0-9]{64}$/.test(ref.digest) && Number.isSafeInteger(ref.length) && ref.length > 0
    && Number.isSafeInteger(ref.size) && ref.size > 0 && ref.size <= maxFragmentBytes, "Invalid event manifest");
}
export function fragmentLength(ref: BlobRef, index: number) {
  validateRef(ref);
  check(Number.isSafeInteger(index) && index >= 0 && index < Math.ceil(ref.length / ref.size), "Invalid fragment index");
  return Math.min(ref.size, ref.length - index * ref.size);
}
export function slotId(slot: number) {
  return "evnt_" + String(slot).padStart(26, "0");
}

// Only shapes emitted by libfx's supplied-World backend are admitted. Canonical
// field order makes retries independent of the caller's property insertion order.
function eventShape(value: unknown, wire: boolean) {
  check(isRecord(value), "Invalid event");
  const { eventType, specVersion, correlationId, eventData } = value;
  check(specVersion === undefined || specVersion === 9, "Unsupported event spec version");
  const version = specVersion === undefined ? {} : { specVersion };
  const allowedFields = ["eventType", "specVersion"];
  if (eventType !== "run_started") allowedFields.push("eventData");
  if (eventType === "step_created") allowedFields.push("correlationId");
  check(Object.keys(value).every(key => allowedFields.includes(key)), "Unsupported event field");
  if (eventType === "run_started") return { eventType, ...version } as const;
  check(isRecord(eventData), "Missing event data");
  const input = eventData.input;
  let bytes: Uint8Array;
  if (wire) {
    check(typeof input === "string", "Invalid encoded event bytes");
    bytes = Buffer.from(input, "base64");
    check(Buffer.from(bytes).toString("base64") === input, "Invalid base64");
  } else {
    check(input instanceof Uint8Array, "Expected event bytes");
    bytes = input;
  }
  if (eventType === "run_created") {
    check(Object.keys(eventData).every(key => ["deploymentId", "workflowName", "input"].includes(key)), "Unsupported run field");
    const { deploymentId, workflowName } = eventData;
    check(typeof deploymentId === "string" && workflowName === "libfx/session", "Invalid run metadata");
    return { eventType, ...version, eventData: { deploymentId, workflowName, input: bytes } } as const;
  }
  check(Object.keys(eventData).every(key => ["stepName", "input"].includes(key)), "Unsupported step field");
  check(eventType === "step_created" && typeof correlationId === "string" && /^step_[A-Za-z0-9._-]{1,128}$/.test(correlationId)
    && eventData.stepName === "fx.log", "Unsupported event");
  return { eventType, ...version, correlationId, eventData: { stepName: "fx.log", input: bytes } } as const;
}
export function encodeEvent(value: unknown) {
  const event = eventShape(value, false);
  const encoded = event.eventType !== "run_started"
    ? { ...event, eventData: { ...event.eventData, input: Buffer.from(event.eventData.input).toString("base64") } }
    : event;
  return Buffer.from(JSON.stringify(encoded));
}
export function decodeEvent(bytes: Buffer) {
  return eventShape(JSON.parse(bytes.toString("utf8")), true);
}
export interface StoredEvent {
  slot: number;
  createdAt: number;
  blob: BlobRef;
}
