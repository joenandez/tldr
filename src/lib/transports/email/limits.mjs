// What the Aegis broker and its mail helper refuse, so the transport never hands them a doomed send.
import { readFileSync } from "node:fs";
import { join } from "node:path";

import { FIXED_SETUP_APP } from "../../aegis_native_distribution.mjs";
import { appendActivityEvent } from "../../tldr_agent_diagnostics.mjs";
import { esc } from "./render/html.mjs";

// Broker rejections a retry cannot fix: the copy fails instead of being released.
export const PERMANENT_BROKER_CODES = new Set([
  "REPLY_PARENT_UNAUTHORIZED",
  "INVALID_REQUEST",
  "UNAUTHORIZED",
]);

// ac-9glj: the installed Aegis mail helper rejects any input field over its cap before any network
// call, and the broker reports that as PROVIDER_UNAVAILABLE, so the copy fails on every attempt. An
// app that states AegisProviderFieldLimit carries a helper whose cap admits every broker field; an
// older one (the 11-23 install) caps each field at 65,536 B. An unreadable plist reads as older.
// shortcut: replaces an oversized HTML twin on old brokers; remove once every install states the cap (ac-9glj.1).
const LEGACY_PROVIDER_FIELD_LIMIT = 65_536;
export function installedProviderFieldLimit(
  plistPath = join(FIXED_SETUP_APP, "Contents", "Info.plist"),
) {
  let plist;
  try {
    plist = readFileSync(plistPath, "utf8");
  } catch {
    return LEGACY_PROVIDER_FIELD_LIMIT;
  }
  const stated =
    /<key>AegisProviderFieldLimit<\/key>\s*<integer>(\d+)<\/integer>/u.exec(
      plist,
    );
  return stated ? Number(stated[1]) : LEGACY_PROVIDER_FIELD_LIMIT;
}

// The HTML twin the helper will accept: the rendered one, else the text as preformatted HTML (the
// helper rejects an empty field, so never none), else a permanent failure the sender sees by name.
export function helperSafeHtml(envelope, row, context = {}) {
  const limit = context.providerFieldLimit ?? installedProviderFieldLimit();
  const htmlBytes = Buffer.byteLength(envelope.html || "");
  if (htmlBytes <= limit) return envelope.html;
  const plain = `<pre style="white-space:pre-wrap;font-family:inherit;margin:0">${esc(envelope.text)}</pre>`;
  const fits = Buffer.byteLength(plain) <= limit;
  appendActivityEvent({
    type: "transport_email_html_dropped_oversize",
    level: fits ? "warn" : "error",
    scope_id: context.scope?.scope_id ?? null,
    cwd: context.scope?.cwd ?? null,
    data: {
      message_id: row.message_id,
      html_bytes: htmlBytes,
      field_limit: limit,
    },
  });
  if (fits) return plain;
  throw Object.assign(new Error("Email not sent"), {
    code: "transport_send_failed",
    retryable: false,
    cause: { code: "HTML_OVER_HELPER_LIMIT" },
  });
}
