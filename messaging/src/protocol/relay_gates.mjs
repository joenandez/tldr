// Read-only views of the files the relay connector writes under <state-root>/relay/
// (homes.json, leases.json) plus the one file the daemon writes (channels.json).
// A missing or corrupt file is "no data": every gate then behaves as it did
// before the relay existed (acad-43 contract). Corruption is logged once per
// file and reason, never thrown, never fatal.
import fs from "node:fs";
import path from "node:path";

import { relayDir } from "./relay_host.mjs";
import { resolveStateRoot } from "./state_root_location.mjs";

const reported = new Set();

function defaultLog(entry) {
  process.stderr.write(`${JSON.stringify(entry)}\n`);
}

function warnOnce(log, file, reason) {
  const id = `${file}\0${reason}`;
  if (reported.has(id)) return;
  reported.add(id);
  log({
    event: "relay_state_unreadable",
    status: "warn",
    params: { file: path.basename(file) },
    result: { reason },
  });
}

/** The parsed object in <state-root>/relay/<name>, or null (absent, unreadable, corrupt, not an object). */
export function readRelayJson(
  name,
  { stateRoot = resolveStateRoot(), log = defaultLog } = {},
) {
  const file = path.join(relayDir(stateRoot), name);
  let text;
  try {
    text = fs.readFileSync(file, "utf8");
  } catch (err) {
    if (err.code !== "ENOENT") warnOnce(log, file, err.code ?? "read_failed");
    return null;
  }
  try {
    const value = JSON.parse(text);
    if (value && typeof value === "object" && !Array.isArray(value))
      return value;
    warnOnce(log, file, "not_an_object");
  } catch {
    warnOnce(log, file, "invalid_json");
  }
  return null;
}

/** True when this host is enrolled (host.json exists). Without it no gate applies and nothing is written. */
export const relayEnrolled = (stateRoot = resolveStateRoot()) =>
  fs.existsSync(path.join(relayDir(stateRoot), "host.json"));

/** homes.json verdict for an agent id: 'mine' | 'elsewhere' | 'unsupported' | 'pending' | null (no data, or an unenrolled host). */
export function homeVerdict(agentId, opts = {}) {
  if (typeof agentId !== "string" || agentId === "") return null;
  if (!relayEnrolled(opts.stateRoot)) return null;
  const homes = readRelayJson("homes.json", opts)?.homes;
  const verdict =
    homes && Object.hasOwn(homes, agentId) ? homes[agentId]?.verdict : null;
  return typeof verdict === "string" ? verdict : null;
}

/** Fenced = verdict 'elsewhere'. unsupported, pending and missing are not fenced. */
export const isHomeFenced = (agentId, opts = {}) =>
  homeVerdict(agentId, opts) === "elsewhere";

/** agents.json fence_mode: 'enforce' only when it says so; missing, unreadable or unenrolled is 'report'. */
export function fenceMode(opts = {}) {
  if (!relayEnrolled(opts.stateRoot)) return "report";
  return readRelayJson("agents.json", opts)?.fence_mode === "enforce"
    ? "enforce"
    : "report";
}

/** homes.json and agents.json read once; for a loop over many agents (a resumer tick). */
export function readFenceSnapshot(opts = {}) {
  const enrolled = relayEnrolled(opts.stateRoot);
  const homes = enrolled ? readRelayJson("homes.json", opts)?.homes : null;
  return {
    mode: fenceMode(opts),
    isFenced: (agentId) =>
      Boolean(homes) &&
      typeof agentId === "string" &&
      Object.hasOwn(homes, agentId) &&
      homes[agentId]?.verdict === "elsewhere",
  };
}

/**
 * The lease gate for one channel key. strict only once the connector has seen a
 * lease (leases.json lease_seen === true) on an enrolled host; before that, and
 * with no relay files, allowed is true exactly as today. Strict: allowed only
 * while the key's state is 'held' and now < valid_until_ms. A key in state
 * 'unsupported' (an old relay) stays allowed.
 */
const lax = (state) => ({
  strict: false,
  allowed: true,
  state,
  validUntilMs: null,
});

export function leaseDecision(
  key,
  { stateRoot = resolveStateRoot(), now = Date.now, log = defaultLog } = {},
) {
  if (!relayEnrolled(stateRoot)) return lax("no_relay");
  const leases = readRelayJson("leases.json", { stateRoot, log });
  if (leases?.lease_seen !== true) return lax("lease_not_seen");
  const entry =
    leases.leases && Object.hasOwn(leases.leases, key)
      ? leases.leases[key]
      : null;
  const state = typeof entry?.state === "string" ? entry.state : "missing";
  const validUntilMs = Number.isFinite(entry?.valid_until_ms)
    ? entry.valid_until_ms
    : null;
  const held =
    state === "held" && validUntilMs !== null && now() < validUntilMs;
  const unsupported = state === "unsupported";
  return {
    strict: !unsupported,
    allowed: held || unsupported,
    state: state === "held" && !held ? "expired" : state,
    validUntilMs,
  };
}

/** The key of one kind (prefix 'slack:' or 'email:') now in channels.json, or null: what this host last published. */
export function publishedChannel(
  prefix,
  { stateRoot = resolveStateRoot(), log = defaultLog } = {},
) {
  if (!relayEnrolled(stateRoot)) return null;
  const list = readRelayJson("channels.json", { stateRoot, log })?.channels;
  return (
    (Array.isArray(list) ? list : []).find(
      (k) => typeof k === "string" && k.startsWith(prefix),
    ) ?? null
  );
}

/**
 * Keeps one kind of key (prefix 'slack:' or 'email:') in channels.json equal to
 * `key` (null removes it). Writes only on a change, atomically, 0600, and only
 * on an enrolled host. Returns true when it wrote.
 */
export function syncChannel(
  prefix,
  key,
  { stateRoot = resolveStateRoot(), log = defaultLog } = {},
) {
  if (!relayEnrolled(stateRoot)) return false;
  const current = readRelayJson("channels.json", { stateRoot, log });
  const list = Array.isArray(current?.channels)
    ? current.channels.filter((k) => typeof k === "string")
    : [];
  const next = [
    ...list.filter((k) => !k.startsWith(prefix)),
    ...(key ? [key] : []),
  ].sort();
  if (
    current?.v === 1 &&
    JSON.stringify([...list].sort()) === JSON.stringify(next)
  )
    return false;
  const target = path.join(relayDir(stateRoot), "channels.json");
  const tmp = `${target}.${process.pid}.tmp`;
  fs.writeFileSync(tmp, `${JSON.stringify({ v: 1, channels: next })}\n`, {
    mode: 0o600,
  });
  fs.renameSync(tmp, target);
  log({
    event: "channels_written",
    status: "info",
    params: { prefix },
    result: { count: next.length },
  });
  return true;
}
