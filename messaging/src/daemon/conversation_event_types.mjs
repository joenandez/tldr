// The six conversation event types and their exact payloads (conversation.events.v1). A payload is an
// object with exactly the listed fields; anything else, or a serialized payload over 16 KiB, is refused.

import { TightbeamError } from "../protocol/envelope.mjs";

export const EVENT_PAYLOAD_CAP_BYTES = 16384;

const text =
  (min, max = Infinity) =>
  (value) =>
    typeof value === "string" && value.length >= min && value.length <= max;
// Well-formed only: SQLite stores a lone surrogate as a replacement character, so such a key would never match itself.
const MESSAGE_KEY = (value) => text(1, 128)(value) && value.isWellFormed();
const OUTCOMES = ["ok", "error", "interrupted"];

// `operator`: the operator (no session tuple) may write this type; sessions may write every type.
export const EVENT_TYPES = Object.freeze({
  turn_started: { fields: {}, operator: false },
  turn_settled: {
    fields: { outcome: (value) => OUTCOMES.includes(value) },
    operator: false,
  },
  error: { fields: { message: text(1, 4096) }, operator: false },
  step: { fields: { text: text(1, 1024) }, operator: false },
  message_delta: {
    fields: { message_key: MESSAGE_KEY, text: text(1) },
    operator: false,
  },
  interrupt_requested: { fields: {}, operator: true },
});

const malformed = (field, message, reason) =>
  new TightbeamError(
    "malformed_request",
    message,
    reason ? { field, reason } : { field },
  );

/** Throws malformed_request unless `type` and `payload` are one of the six events; returns the type's definition. */
export function validateEvent(type, payload) {
  const definition =
    typeof type === "string" && Object.hasOwn(EVENT_TYPES, type)
      ? EVENT_TYPES[type]
      : null;
  if (!definition)
    throw malformed(
      "type",
      `type must be one of ${Object.keys(EVENT_TYPES).join(", ")}`,
    );
  if (!payload || typeof payload !== "object" || Array.isArray(payload))
    throw malformed("payload", "payload must be an object");
  const unknown = Object.keys(payload).find(
    (key) => !Object.hasOwn(definition.fields, key),
  );
  if (unknown !== undefined)
    throw malformed(
      `payload.${unknown}`,
      `${type} does not accept payload.${unknown}`,
    );
  for (const [name, valid] of Object.entries(definition.fields)) {
    if (!valid(payload[name]))
      throw malformed(
        `payload.${name}`,
        `${type} requires a valid payload.${name}`,
      );
  }
  if (
    Buffer.byteLength(JSON.stringify(payload), "utf8") > EVENT_PAYLOAD_CAP_BYTES
  ) {
    throw malformed(
      "payload",
      `payload is over ${EVENT_PAYLOAD_CAP_BYTES} bytes serialized`,
      "payload_too_large",
    );
  }
  return definition;
}
