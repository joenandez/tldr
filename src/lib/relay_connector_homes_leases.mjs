/* eslint-disable no-await-in-loop -- ops ride the link one at a time by design */
// Channel leases (acad-43): one owner host per Slack app / email inbox. Acquire on connect, renew every
// 10 s, release on removal or shutdown; write R/leases.json for the tldr daemon, which stops its listener
// at valid_until (send time + ttl - 5 s) and runs it only while the state is held. `e` is { io, st }.
import { readOwnFile } from "./relay_connector_homes_files.mjs";

const UNKNOWN = "unknown_frame"; // an old relay's answer to a frame it does not know
const RENEW_MS = 10_000;
const SAFETY_MS = 5_000;
const SHUTDOWN_RELEASE_MS = 2_000;
const NOT_HELD = Object.freeze({ state: "elsewhere", valid_until_ms: 0 });

async function op({ io, st }, name, key) {
  const sentAt = io.now();
  const r = await io.ctx.link.lease(name, key);
  if (r.ok) return { ...r, sentAt };
  if (r.code !== UNKNOWN)
    io.warn("relay_lease_op_failed", {
      op: name,
      channel_key: key,
      code: r.code,
    });
  else if (!st.unsupported)
    io.ctx.log({
      event: "relay_leases_unsupported",
      status: "ok",
      result: {
        note: "the relay answered unknown_frame: an older relay; channels run as before",
      },
    });
  st.unsupported ||= r.code === UNKNOWN;
  return r;
}

function record({ io, st }, key, r) {
  st.seen = true;
  const state = r.held ? "held" : "elsewhere";
  if (st.leases.get(key)?.state !== state)
    io.ctx.log({
      event: "relay_lease_state",
      status: "ok",
      result: { channel_key: key, state, epoch: r.epoch },
    });
  st.leases.set(
    key,
    r.held
      ? { state, valid_until_ms: r.sentAt + r.ttl_ms - SAFETY_MS }
      : NOT_HELD,
  );
}

function flush({ io, st }, force) {
  if (st.channels === null) return;
  const out = {};
  for (const key of st.channels)
    out[key] = st.unsupported
      ? { state: "unsupported", valid_until_ms: 0 }
      : (st.leases.get(key) ?? NOT_HELD);
  const body = { v: 1, lease_seen: st.seen, leases: out };
  const text = JSON.stringify(body);
  if (!force && text === st.lastText) return;
  st.lastText = io.write("leases.json", body) ? text : null;
}

// Stop first (the file says not held), then give the key back to the relay.
async function drop(e, key) {
  const wasHeld = e.st.leases.get(key)?.state === "held";
  e.st.leases.set(key, NOT_HELD);
  if (wasHeld) {
    flush(e, true);
    await op(e, "release", key);
  }
  e.st.leases.delete(key);
}

async function renewAll(e) {
  const { st } = e;
  for (const key of st.channels) {
    if (st.unsupported) return;
    const held = st.leases.get(key)?.state === "held";
    const r = await op(e, held ? "renew" : "acquire", key);
    if (r.ok) record(e, key, r);
  }
}

async function sync(e, t, changed) {
  const { io, st } = e;
  const idle = !changed && t - st.lastLease < io.cfg("leaseRenewMs", RENEW_MS);
  if (st.channels === null || st.unsupported || idle) return false;
  st.lastLease = t;
  for (const key of [...st.leases.keys()])
    if (!st.channels.includes(key)) await drop(e, key);
  await renewAll(e);
  return true;
}

// Mark every held lease not held at once, then (bounded) tell the relay.
async function shutdown(e, connected) {
  const held = [...e.st.leases]
    .filter(([, l]) => l.state === "held")
    .map(([k]) => k);
  for (const key of held) e.st.leases.set(key, NOT_HELD);
  flush(e, false);
  if (!connected) return;
  const timer = new Promise((resolve) =>
    setTimeout(resolve, SHUTDOWN_RELEASE_MS).unref(),
  );
  const release = async () => {
    for (const key of held) await op(e, "release", key);
  };
  await Promise.race([release().catch(() => {}), timer]);
}

export function createLeases(io) {
  const file = readOwnFile(io.dir, "leases.json");
  const st = {
    channels: null,
    leases: new Map(), // key -> { state, valid_until_ms }
    lastLease: -Infinity,
    unsupported: false,
    seen: file?.lease_seen === true, // sticky: once leases exist, the daemon is strict
    lastText: null,
  };
  const e = { io, st };
  return {
    setChannels: (list) => (st.channels = list),
    reset() {
      Object.assign(st, { unsupported: false, lastLease: -Infinity });
      st.leases.clear();
    },
    sync: (t, changed) => sync(e, t, changed),
    flush: (force) => flush(e, force),
    shutdown: (connected) => shutdown(e, connected),
  };
}
