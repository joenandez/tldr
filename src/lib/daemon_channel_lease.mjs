import { createHash } from "node:crypto";

import {
  leaseDecision,
  publishedChannel,
  syncChannel,
} from "../../messaging/src/protocol/relay_gates.mjs";
import { readOwnerCredentials } from "./owner_credentials.mjs";
import { readSlackCredentials } from "./slack_credentials.mjs";

// Channel ownership gates (acad-43). Before the connector has seen a lease, or
// with no relay, every gate allows, exactly as before. See relay_gates.mjs.

const stderrLog = (entry) => process.stderr.write(`${JSON.stringify(entry)}\n`);

// One channel_lease_gate line per change of (state, action), never per tick.
function gateLogger(log, logged = new Map()) {
  return (key, decision, action) => {
    const seen = `${decision.state}:${action}`;
    if (logged.get(key) === seen) return;
    logged.set(key, seen);
    log({
      event: "channel_lease_gate",
      status: action === "run" ? "info" : "warn",
      params: { key },
      result: { state: decision.state, action },
    });
  };
}
const emailGateLog = new Map();

// xapp-1-<APPID>-<n>-<secret>: the app id is the third field of the app token.
// shortcut: if Slack ever changes that shape, fall back to a hash of the token
// (stable per app token but not across a token rotation); the bot user id would
// need an auth.test call, which a synchronous gate cannot make.
export function slackChannelKey({ appToken, teamId }) {
  const embedded = /^xapp-\d+-([A-Za-z0-9]+)-/u.exec(appToken)?.[1];
  const app =
    embedded ??
    `tok${createHash("sha256").update(appToken).digest("hex").slice(0, 12)}`;
  return `slack:${teamId ?? "unknown"}:${app}`;
}

// What the poll-only daemon's config calls the inbox when Aegis holds the real
// one. It names no inbox, so it must never become a channel key.
export const PLACEHOLDER_INBOX = "aegis-protected-bound-inbox";

// email:<first 16 hex of sha256(inbox id)>: no address on the wire, in channels.json, leases.json, logs or
// the relay db. The id is trimmed and lowercased so two hosts on one inbox compute the same key.
export const emailChannelKey = (inboxId) =>
  `email:${createHash("sha256").update(String(inboxId).trim().toLowerCase()).digest("hex").slice(0, 16)}`;

const HASHED_KEY = /^email:[0-9a-f]{16}$/u;
const lastGoodEmailKey = new Map(); // state root -> the last key read successfully

// The real bound inbox: the configured id, or for the placeholder the inbox id in the local owner
// credentials (Linux/WSL, no Aegis). On a Mac Aegis holds the inbox and no tldr read exposes its id
// (status_safe returns a status word, setup_state_safe a masked address), so there is no key and no gate
// there (pending requester decision, acad-67). { id } on success, { id: null } when there is none,
// { failed: true } when the credentials exist but cannot be read.
function realInboxId(inboxId, { readOwner, log }) {
  if (inboxId !== PLACEHOLDER_INBOX) return { id: inboxId };
  try {
    return { id: readOwner({})?.inboxId || null };
  } catch (error) {
    const code = error?.code ?? "unknown";
    if (code !== "owner_credentials_missing")
      log({
        event: "channel_lease_inbox_unreadable",
        status: "warn",
        result: { code },
      });
    return code === "owner_credentials_missing"
      ? { id: null }
      : { failed: true };
  }
}

// A read error never opens the gate: the last good key, else the one already published, stays in force.
function emailKeyFor(inboxId, opts) {
  const read = realInboxId(inboxId, opts);
  if (read.failed)
    return (
      lastGoodEmailKey.get(opts.stateRoot) ??
      [publishedChannel("email:", opts)].find((k) =>
        HASHED_KEY.test(k ?? ""),
      ) ??
      null
    );
  const key = read.id ? emailChannelKey(read.id) : null;
  if (key) lastGoodEmailKey.set(opts.stateRoot, key);
  else lastGoodEmailKey.delete(opts.stateRoot);
  return key;
}

/** The email poll gate: publishes email:<hash of the bound inbox> to channels.json, then decides. */
export function emailPollGate(
  inboxId,
  { stateRoot, now, log = stderrLog, readOwner = readOwnerCredentials } = {},
) {
  const opts = { stateRoot, now, log, readOwner };
  const key = emailKeyFor(inboxId, opts);
  syncChannel("email:", key, opts); // every call: channels.json repairs itself
  if (!key) return { allowed: true, deadlineMs: null };
  const decision = leaseDecision(key, opts);
  gateLogger(log, emailGateLog)(
    key,
    decision,
    decision.allowed ? "run" : "skip_poll",
  );
  return {
    allowed: decision.allowed,
    deadlineMs: decision.strict ? decision.validUntilMs : null,
  };
}

// The slack key for an identity. A read error never caches a null key: the last good key (or the one
// already published) stays, so the gate keeps denying while the lease is elsewhere, and the read is retried
// on the next tick. channels.json is synced on every call so it repairs itself.
function slackKeyReader({ home, readCredentials, log, opts }) {
  let known = { identity: undefined, key: null };
  let lastError = null;
  const readKey = (identity) => {
    try {
      const credentials = identity === null ? null : readCredentials({ home });
      return { key: credentials ? slackChannelKey(credentials) : null };
    } catch (error) {
      const code = error?.code ?? "unknown";
      if (lastError !== code)
        log({
          event: "channel_lease_credentials_unreadable",
          status: "warn",
          result: { code },
        });
      lastError = code;
      return { failed: true };
    }
  };
  return (identity) => {
    if (known.identity !== identity) {
      const read = readKey(identity);
      if (!read.failed) {
        known = { identity, key: read.key };
        lastError = null;
      } else if (known.key === null)
        known = { identity: undefined, key: publishedChannel("slack:", opts) };
    }
    syncChannel("slack:", known.key, opts);
    return known.key;
  };
}

/**
 * The Slack listener gate. guard(identity, onLost) is called once per daemon
 * tick: it publishes slack:<team>:<app> to channels.json, and under a strict
 * lease returns false (calling onLost) when the key is not held. It also arms
 * a timer at valid_until_ms that re-reads leases.json and calls onLost unless
 * the connector renewed, so a lost lease stops the listener without waiting
 * for the next tick.
 */
export function createSlackLease({
  home,
  stateRoot,
  now = Date.now,
  setTimer = setTimeout,
  clearTimer = clearTimeout,
  readCredentials = readSlackCredentials,
  log = stderrLog,
} = {}) {
  const opts = { stateRoot, now, log };
  let timer = null;
  const keyFor = slackKeyReader({ home, readCredentials, log, opts });
  const logGate = gateLogger(log);

  const disarm = () => {
    clearTimer(timer);
    timer = null;
  };

  const arm = (key, validUntilMs, onLost) => {
    disarm();
    timer = setTimer(
      () => {
        timer = null;
        const decision = leaseDecision(key, opts);
        if (!decision.allowed) {
          logGate(key, decision, "stop_listener");
          onLost();
        } else if (decision.strict) arm(key, decision.validUntilMs, onLost);
      },
      Math.max(0, validUntilMs - now()),
    );
    timer?.unref?.();
  };

  return {
    disarm,
    guard(identity, onLost) {
      disarm();
      const key = keyFor(identity);
      if (!key) return true;
      const decision = leaseDecision(key, opts);
      logGate(key, decision, decision.allowed ? "run" : "stop_listener");
      if (!decision.allowed) onLost();
      else if (decision.strict) arm(key, decision.validUntilMs, onLost);
      return decision.allowed;
    },
  };
}
