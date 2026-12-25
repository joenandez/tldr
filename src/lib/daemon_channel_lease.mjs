import { createHash } from "node:crypto";

import {
  leaseDecision,
  publishedChannel,
  syncChannel,
} from "../../messaging/src/protocol/relay_gates.mjs";
import { usesLocalClient } from "./agentmail_local_client.mjs";
import { brokerInboxKey } from "./daemon_broker_inbox_key.mjs";
import { readOwnerCredentials } from "./owner_credentials.mjs";
import { readSlackCredentials } from "./slack_credentials.mjs";

// Channel ownership gates. Before the connector has seen a lease, or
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

// Before the lease is resolved on a Mac the key is "unresolved": a strict lease denies the poll until the
// broker answers, because it may be held by another host. A legacy broker is not unresolved: no key, no gate.
const UNRESOLVED = Symbol("email key unresolved");
const UNRESOLVED_KEY = "email:unresolved"; // never in leases.json, so a strict lease treats it as missing

// Linux/WSL: the inbox id in the local owner credentials. { id }, { id: null } when absent, { failed }
// when they exist but cannot be read.
function ownerInboxId(readOwner, log) {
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

// The real bound inbox, by the same platform routing as inbound delivery: on Linux/WSL (no Aegis) the
// owner credentials; elsewhere the key the broker gave (daemon_broker_inbox_key.mjs), so stray Linux
// credentials never override it. { id } or { key } on success, { id: null } when there is none,
// { unresolved } when the broker has not answered, { failed } when the credentials cannot be read.
function realInboxId(inboxId, { readOwner, log, stateRoot, platform, now }) {
  if (inboxId !== PLACEHOLDER_INBOX) return { id: inboxId };
  return usesLocalClient({ platform })
    ? ownerInboxId(readOwner, log)
    : brokerInboxKey(stateRoot, (now ?? Date.now)());
}

// A read error never opens the gate: the last good key, else the one already published, stays in force.
// With neither, a broker that has not answered is UNRESOLVED (denied under a strict lease).
function emailKeyFor(inboxId, opts) {
  const read = realInboxId(inboxId, opts);
  if (read.failed || read.unresolved)
    return (
      lastGoodEmailKey.get(opts.stateRoot) ??
      [publishedChannel("email:", opts)].find((k) =>
        HASHED_KEY.test(k ?? ""),
      ) ??
      (read.unresolved ? UNRESOLVED : null)
    );
  const key = read.key ?? (read.id ? emailChannelKey(read.id) : null);
  if (key) lastGoodEmailKey.set(opts.stateRoot, key);
  else lastGoodEmailKey.delete(opts.stateRoot);
  return key;
}

/**
 * The email poll gate: publishes email:<hash of the bound inbox> to channels.json, then decides.
 * inboxKey is the 16 hex the poll child must still see at the broker (macOS placeholder inbox only).
 */
export function emailPollGate(
  inboxId,
  {
    stateRoot,
    now,
    log = stderrLog,
    readOwner = readOwnerCredentials,
    platform = process.platform,
  } = {},
) {
  const opts = { stateRoot, now, log, readOwner, platform };
  const key = emailKeyFor(inboxId, opts);
  const unresolved = key === UNRESOLVED;
  if (!unresolved) syncChannel("email:", key, opts); // every call: channels.json repairs itself
  if (!key) return { allowed: true, deadlineMs: null, inboxKey: null };
  const decision = leaseDecision(unresolved ? UNRESOLVED_KEY : key, opts);
  gateLogger(log, emailGateLog)(
    unresolved ? UNRESOLVED_KEY : key,
    decision,
    decision.allowed ? "run" : "skip_poll",
  );
  const bound =
    inboxId === PLACEHOLDER_INBOX &&
    !unresolved &&
    !usesLocalClient({ platform });
  return {
    allowed: decision.allowed,
    deadlineMs: decision.strict ? decision.validUntilMs : null,
    inboxKey: bound ? key.slice("email:".length) : null,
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
