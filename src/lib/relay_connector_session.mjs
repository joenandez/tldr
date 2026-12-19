/* eslint-disable no-await-in-loop -- ticks run one after the other by design */
// The connector's link lifecycle: connect (Ed25519 hello), run ticks while the link is up, reconnect
// with backoff. ctx carries host, waker, WebSocketImpl and signal (set by runConnector).
import {
  readPeers,
  relayWsUrl,
  signHello,
  writePeers,
} from "../../messaging/src/protocol/relay_host.mjs";
import { isDaemonDown, waitForDaemon } from "./relay_connector_daemon.mjs";
import { pullAndApply } from "./relay_connector_inbound.mjs";
import { createLink } from "./relay_connector_link.mjs";
import { pruneDue } from "./relay_connector_map.mjs";
import { outboundNow, outboundTick } from "./relay_connector_pump.mjs";

export const EX_CONFIG = 78;
export const REPAIR = "re-enroll this machine: tightbeam relay enroll --force";

export class Fatal extends Error {
  constructor(code, message, { hint, exitCode = 1 } = {}) {
    super(message);
    Object.assign(this, { code, hint, exitCode });
  }
}

// One page per tick: with a backlog the next tick follows at once. Replies are also pumped inside a paced
// page (ctx.outboundNow), so a catch-up never holds a reply back for the length of a page.
async function inboundTick(ctx) {
  const page = await pullAndApply(ctx);
  if (page.full) ctx.waker.wake();
}

async function daemonBack(ctx) {
  ctx.subscribed.clear();
  ctx.proxyCache?.clear(); // a daemon that was away may have been restored, reset or taken over: register again
  await waitForDaemon(ctx.daemon, {
    log: ctx.log,
    sleep: ctx.sleep,
    signal: ctx.signal,
    retryMs: ctx.config.daemonRetryMs,
    // Leases and home claims never depend on the daemon: renew them while it is down.
    onWait: () => ctx.homes.tick(),
  });
  ctx.checkApp(); // a daemon that came back with another agent app owns other proxies (L5)
  ctx.log({ event: "relay_connector_daemon_back", status: "ok" });
}

// Runs while the link is up. Daemon trouble waits for the daemon; link trouble ends the session.
async function session(ctx) {
  let lastSweep = 0;
  ctx.outboundNow = () => outboundNow(ctx);
  while (ctx.link.connected && !ctx.signal.aborted) {
    const sweep = Date.now() - lastSweep >= ctx.config.sweepMs;
    try {
      await ctx.homes.tick();
      await inboundTick(ctx);
      await outboundTick(ctx, sweep);
      if (sweep) lastSweep = Date.now();
      await pruneDue(ctx);
    } catch (error) {
      if (!isDaemonDown(error)) throw error;
      await daemonBack(ctx);
    }
    await ctx.waker.wait(ctx.config.tickMs);
  }
  // Abort: give the channel leases and tombstoned homes back while the link is still up (reconnectLoop
  // closes it right after this returns).
  if (ctx.signal.aborted) await ctx.homes.shutdown();
}

// The CLI resolves `@label` from peers.json, so the relay's peer list is mirrored there (design §2).
function applyPeers(ctx, peers) {
  ctx.peers = new Map(peers.map((p) => [p.host_id, p.label]));
  if (JSON.stringify(readPeers(ctx.stateRoot)) === JSON.stringify(peers))
    return;
  writePeers(ctx.stateRoot, peers);
  ctx.log({
    event: "relay_peers_updated",
    status: "ok",
    result: { peers: peers.length },
  });
}

function logWelcome(ctx, welcome, started) {
  ctx.log({
    event: "relay_connected",
    status: "ok",
    result: {
      label: welcome.label,
      acked_seq: welcome.acked_seq,
      head_seq: welcome.head_seq,
      peers: welcome.peers.length,
    },
    latency_ms: Date.now() - started,
  });
  if (welcome.conflict)
    ctx.log({
      event: "relay_host_conflict",
      status: "warn",
      result: {
        note: "another copy of this host identity was refused; it is cloned",
      },
    });
}

async function connectLink(ctx) {
  const { host } = ctx;
  const link = createLink({
    url: relayWsUrl(host.relay_url),
    hostId: host.host_id,
    sign: (nonce) => signHello(ctx.stateRoot, host.host_id, nonce),
    log: ctx.log,
    WebSocketImpl: ctx.WebSocketImpl,
    probeMs: ctx.config.probeMs,
    silenceMs: ctx.config.silenceMs,
    watchMs: ctx.config.watchMs,
    onNudge: (head) => {
      ctx.headSeq = Math.max(ctx.headSeq, head);
      ctx.waker.wake();
    },
    onWelcome: (welcome) => applyPeers(ctx, welcome.peers),
    onClose: (reason, relayError) => {
      ctx.homes.markDown();
      ctx.log({
        event: "relay_disconnected",
        status: "closed",
        result: { reason, relay_error: relayError },
      });
    },
  });
  const started = Date.now();
  const welcome = await link.connect();
  ctx.link = link;
  Object.assign(ctx, {
    afterSeq: welcome.acked_seq,
    ackedSeq: welcome.acked_seq,
    headSeq: welcome.head_seq,
    express: null,
  });
  ctx.homes.onConnect();
  ctx.parked.clear(); // re-read from the ack cursor: a parked mail parks again at once
  applyPeers(ctx, welcome.peers);
  logWelcome(ctx, welcome, started);
}

const FATAL_RELAY = {
  revoked: "the relay revoked this host",
  auth_failed: "the relay refused this host's signature",
};

function fatalFor(error) {
  if (error instanceof Fatal) return error;
  const message = FATAL_RELAY[error.code];
  return message ? new Fatal(error.code, message, { hint: REPAIR }) : null;
}

// duplicate_host is often our own previous socket still inside the relay's 20 s liveness window, so
// it is retried with backoff (5 s, 10 s, 20 s); only a conflict lasting duplicateGraceMs is fatal (78).
function duplicateDelay(ctx, state, error) {
  state.duplicateSince ??= Date.now();
  const elapsed = Date.now() - state.duplicateSince;
  ctx.log({
    event: "relay_connector_duplicate_host",
    status: "retry",
    result: { elapsed_ms: elapsed, code: error.code },
  });
  if (elapsed > ctx.config.duplicateGraceMs)
    throw new Fatal(
      "duplicate_host",
      "another connector holds this host identity",
      { hint: REPAIR, exitCode: EX_CONFIG },
    );
  const [first, max] = ctx.config.duplicateBackoffMs;
  state.duplicateDelay = Math.min((state.duplicateDelay ?? first / 2) * 2, max);
  return state.duplicateDelay;
}

function otherEnd(ctx, state, error) {
  state.duplicateSince = null;
  ctx.log({
    event: "relay_session_ended",
    status: "retry",
    result: { code: error.code ?? "error", message: error.message },
    params: { retry_ms: state.delay },
  });
  const wait = state.delay;
  state.delay = Math.min(state.delay * 2, ctx.config.reconnectMs[1]);
  return wait;
}

// One connect + session; returns how long to wait before the next attempt.
async function attempt(ctx, state) {
  try {
    await connectLink(ctx);
    Object.assign(state, {
      delay: ctx.config.reconnectMs[0],
      duplicateSince: null,
      duplicateDelay: null,
    });
    await session(ctx);
    return state.delay;
  } catch (error) {
    const fatal = fatalFor(error);
    if (fatal) throw fatal;
    return error.code === "duplicate_host"
      ? duplicateDelay(ctx, state, error)
      : otherEnd(ctx, state, error);
  }
}

export async function reconnectLoop(ctx) {
  const state = { delay: ctx.config.reconnectMs[0] };
  while (!ctx.signal.aborted) {
    const wait = await attempt(ctx, state);
    ctx.link?.close();
    if (!ctx.signal.aborted) await ctx.sleep(wait);
  }
}
