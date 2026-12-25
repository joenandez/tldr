// The session-identity capture spec for a runtime Helm launches directly (or through a
// delegating provider that names none): the same manifest-shaped spec the shared strict
// capture reads, so no path keeps its own extractor.

import { getRegistry } from "./adapters/builtin_registry.mjs";
import { delegatedCaptureSpec } from "./provider_delegation.mjs";

// Claude stream-json names its session on every record; a runtime that announces itself
// (Academy's Pi) adds its own `runtime`.
export const STREAM_JSON_CAPTURE = Object.freeze({
  strategy: "stdout_parse",
  from: "stdout",
  parse: "jsonl",
  path: "$.session_id",
  runtime_path: "$.runtime",
});

export function captureSpecForAgent(agent) {
  if (agent === "claude") {
    // A direct stream still follows the manifest's runtime rules (Pi's init event), declared once.
    const rules = delegatedCaptureSpec("claude")?.runtime_rules;
    return rules
      ? { ...STREAM_JSON_CAPTURE, runtime_rules: rules }
      : STREAM_JSON_CAPTURE;
  }
  const own = getRegistry().get(agent)?.raw?.session_id?.capture;
  const spec = own?.strategy === "stdout_parse" ? own : null;
  return spec || delegatedCaptureSpec(agent);
}
