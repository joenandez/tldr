// Manifest validation of a `session_id` block (mintable, or one capture strategy).

import { isObject } from "./identity_record.mjs";

const VALID_CAPTURE_STRATEGIES = new Set(["stdout_parse", "sidecar_diff"]);
const VALID_PARSE_FORMATS = new Set(["json", "jsonl", "regex"]);

function need(ok, message) {
  if (!ok) throw new Error(`manifest: ${message}`);
}

function validateStdoutParse(capture) {
  need(
    VALID_PARSE_FORMATS.has(capture.parse),
    `capture.parse must be one of [${[...VALID_PARSE_FORMATS].join("|")}]`,
  );
  if (capture.parse === "regex") {
    need(
      typeof capture.pattern === "string",
      "capture.pattern required for regex parse",
    );
  } else {
    need(
      typeof capture.path === "string",
      "capture.path required for json/jsonl parse",
    );
  }
}

function validateSidecarDiff(capture) {
  need(
    Array.isArray(capture.snapshot?.argv) && capture.snapshot.argv.length > 0,
    "capture.snapshot.argv required for sidecar_diff",
  );
  need(
    typeof capture.snapshot.id_path === "string",
    "capture.snapshot.id_path required for sidecar_diff",
  );
}

const validRuleMatch = (match) =>
  match === undefined || (isObject(match) && Object.keys(match).length > 0);

function validateRuntimeRules(rules) {
  if (rules === undefined) return;
  need(
    rules && typeof rules === "object" && !Array.isArray(rules),
    "capture.runtime_rules must be a map of runtime to rule",
  );
  for (const [runtime, rule] of Object.entries(rules)) {
    need(
      typeof rule?.value_pattern === "string",
      `capture.runtime_rules.${runtime}.value_pattern must be a string`,
    );
    try {
      new RegExp(rule.value_pattern);
    } catch {
      need(
        false,
        `capture.runtime_rules.${runtime}.value_pattern must be valid regex`,
      );
    }
    need(
      validRuleMatch(rule.match),
      `capture.runtime_rules.${runtime}.match must be a non-empty map of field to value`,
    );
  }
}

function validateOptionalFields(capture) {
  validateRuntimeRules(capture.runtime_rules);
  need(
    capture.runtime_path === undefined ||
      typeof capture.runtime_path === "string",
    "capture.runtime_path must be a string",
  );
  if (capture.value_pattern === undefined) return;
  need(
    typeof capture.value_pattern === "string",
    "capture.value_pattern must be a string",
  );
  try {
    new RegExp(capture.value_pattern);
  } catch {
    need(false, "capture.value_pattern must be valid regex");
  }
}

export function validateSessionIdBlock(sid) {
  need(sid && typeof sid === "object", "session_id block required");
  const capture =
    sid.capture && typeof sid.capture === "object" ? sid.capture : null;
  need(
    sid.mintable === true || capture,
    "session_id must declare mintable:true or capture",
  );
  if (!capture) return;
  need(
    VALID_CAPTURE_STRATEGIES.has(capture.strategy),
    `capture.strategy must be one of [${[...VALID_CAPTURE_STRATEGIES].join("|")}]; got ${JSON.stringify(capture.strategy)}`,
  );
  const validateStrategy =
    capture.strategy === "stdout_parse"
      ? validateStdoutParse
      : validateSidecarDiff;
  validateStrategy(capture);
  validateOptionalFields(capture);
}
