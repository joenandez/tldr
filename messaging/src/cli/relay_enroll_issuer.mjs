// What a signed-issuer host adds to `tightbeam relay enroll|status`. A signed host re-reads its
// token file on every connect, so host.json records the path (never the token).
import fs from "node:fs";
import path from "node:path";

import {
  normalizeRelayUrl,
  relayDir,
  writeHost,
} from "../protocol/relay_host.mjs";

export class RelayEnrollError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

export function readToken(tokenFile) {
  let token;
  try {
    token = fs.readFileSync(tokenFile, "utf8").trim();
  } catch (err) {
    throw new RelayEnrollError(
      "usage_error",
      `cannot read --token-file: ${err.code ?? err.message}`,
    );
  }
  if (!token)
    throw new RelayEnrollError("usage_error", "--token-file is empty");
  return token;
}

// The enroll response's optional `issuer` flag: absent (a local host) or a boolean.
export const isIssuerFlag = (v) => v === undefined || typeof v === "boolean";

// What an existing host.json means for this call, given the token the caller passed. "reuse" = today's
// no-op; "token_file" = a signed host, only the token path moves (no network); "needs_reenroll" = a local
// host offered a signed token, which only --reenroll may swap (new key).
export function issuerPlan(existing, token) {
  if (existing.issuer === true) return "token_file";
  return token.startsWith("tlr_") ? "reuse" : "needs_reenroll";
}

// Extra host.json fields for a fresh enroll. A local host's host.json is unchanged.
// The token's unverified `sub` (the relay verifies it), or null: used only to keep a host on one subject.
export function tokenSubject(token) {
  try {
    const sub = JSON.parse(
      Buffer.from(token.split(".")[1], "base64url").toString("utf8"),
    ).sub;
    return typeof sub === "string" ? sub : null;
  } catch {
    return null;
  }
}

export const issuerHostFields = (res, tokenFile, token) =>
  res.issuer === true
    ? {
        issuer: true,
        token_file: path.resolve(tokenFile),
        subject: tokenSubject(token),
      }
    : {};

// A local host's token file, or null when it is gone, unreadable or empty: the one-use token is spent, so a
// re-run of the original command stays today's no-op (grants repair).
function spentToken(tokenFile) {
  try {
    return readToken(tokenFile);
  } catch {
    return null;
  }
}

function requireSameRelay(existing, relay) {
  const wanted = normalizeRelayUrl(relay);
  if (wanted !== existing.relay_url)
    throw new RelayEnrollError(
      "usage_error",
      `this host is enrolled at ${existing.relay_url}, not ${wanted}; pass --reenroll to enroll it at the new relay (new key)`,
    );
}

// What an existing host.json means for this call: "enroll" = fresh, else issuerPlan's answer.
export function existingPlan({ existing, relay, tokenFile }) {
  if (relay) requireSameRelay(existing, relay);
  if (!relay || !tokenFile) return "reuse";
  // A signed host's bad path fails now, not at the next connect.
  const token =
    existing.issuer === true ? readToken(tokenFile) : spentToken(tokenFile);
  if (!token) return "reuse";
  const plan = issuerPlan(existing, token);
  if (plan === "needs_reenroll")
    throw new RelayEnrollError(
      "usage_error",
      "this host enrolled with a local token; pass --reenroll to enroll it again with a signed token (new key)",
    );
  return plan;
}

export const moveTokenFile = (stateRoot, existing, tokenFile) =>
  writeHost(stateRoot, { ...existing, token_file: path.resolve(tokenFile) });

// The connector's link state (src/lib/relay_connector_token.mjs writes relay/link.json), or null.
function readLink(stateRoot) {
  try {
    return JSON.parse(
      fs.readFileSync(path.join(relayDir(stateRoot), "link.json"), "utf8"),
    );
  } catch {
    return null;
  }
}

export const issuerStatus = (host, stateRoot) => ({
  ...(host.issuer === true ? { issuer: true } : {}),
  link: readLink(stateRoot),
});
