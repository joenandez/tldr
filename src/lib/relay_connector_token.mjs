// The signed-issuer token file and the link state the connector publishes. The token is read
// fresh from the file named in host.json and goes only into the hello frame: never into a log, status,
// error message, argv or env.
import fs from "node:fs";
import path from "node:path";

import {
  readHost,
  relayDir,
  writeDurableFile,
} from "../../messaging/src/protocol/relay_host.mjs";

// Read by relayStatus (messaging/ never imports src/lib): keep the name in step with relay_enroll.mjs.
export const LINK_FILE = "link.json";
// The relay refusals that wait for a new token instead of ending the process.
export const TOKEN_CODES = new Set([
  "token_revoked",
  "token_invalid",
  "token_missing",
]);

// The token path now in host.json (enroll may have moved it), else the one read at start.
export function tokenFileOf(ctx) {
  try {
    return readHost(ctx.stateRoot)?.token_file ?? ctx.host.token_file;
  } catch {
    return ctx.host.token_file;
  }
}

// The trimmed token, or null when the file is missing, unreadable or empty.
export function readTokenFile(file) {
  try {
    return fs.readFileSync(file, "utf8").trim() || null;
  } catch {
    return null;
  }
}

// Writes {state, code, since} to relay/link.json when state or code changed. A failed write is logged, never fatal.
export function setLink(ctx, state, code = null) {
  if (ctx.linkState?.state === state && ctx.linkState.code === code) return;
  const link = { state, code, since: new Date().toISOString() };
  try {
    writeDurableFile(
      path.join(relayDir(ctx.stateRoot), LINK_FILE),
      `${JSON.stringify(link)}\n`,
    );
    ctx.linkState = link;
  } catch (error) {
    ctx.log({
      event: "relay_link_state_write_failed",
      status: "warn",
      result: { message: error.message },
    });
  }
}
