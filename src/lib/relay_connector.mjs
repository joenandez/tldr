// The relay connector: one process per state root. Carries Tightbeam mail between the local daemon
// (as the agent app, client API only) and the relay (WebSocket, Ed25519 hello). Run directly:
//   node src/lib/relay_connector.mjs        (TIGHTBEAM_STATE_ROOT, else the daemon's default root)
// Exit codes: 78 (EX_CONFIG) only for relay_app_changed (at once), key_rotated (at once) and duplicate_host
// (after 60 s of it persisting), which a restart cannot fix (systemd RestartPreventExitStatus=78); any other fatal error exits 1.
import { randomUUID } from "node:crypto";
import { basename } from "node:path";

import {
  readHost,
  readPeers,
} from "../../messaging/src/protocol/relay_host.mjs";
import { logStateFsCheck } from "../../messaging/src/protocol/state_fs_check.mjs";
import { resolveStateRoot } from "../../messaging/src/protocol/state_root_location.mjs";
import {
  createDaemon,
  missingGrants,
  sleepMs,
  waitForDaemon,
} from "./relay_connector_daemon.mjs";
import { createHomes } from "./relay_connector_homes.mjs";
import { openConnectorMap } from "./relay_connector_map.mjs";
import {
  EX_CONFIG,
  Fatal,
  REPAIR,
  reconnectLoop,
} from "./relay_connector_session.mjs";

export { EX_CONFIG };
// idleCheckpoint: { idleMs, tickMs } overrides the idle WAL checkpoint timing in tests.
const DEFAULTS = {
  tickMs: 2_000,
  sweepMs: 30_000,
  // Equal to the link's op timeout. A kill -9 inside the claim RPC loses the token, so that one delivery waits out the lease.
  leaseMs: 20_000,
  retryScale: 1,
  blockedHoldMs: 120_000, // our own unacked outbound mail may hold an inbound conversation this long, then it is parked
  retentionMs: 7 * 24 * 3600_000, // terminal rows in connector.db are kept this long
  pruneMs: 3600_000,
  catchupDuty: 0.05, // a backlog is committed while the daemon is busy with it about this fraction of the time
  probeMs: 10_000, // link liveness: probe after this much silence, close after silenceMs
  silenceMs: 25_000,
  watchMs: 1_000,
  reconnectMs: [1_000, 30_000],
  duplicateGraceMs: 60_000,
  duplicateBackoffMs: [5_000, 20_000],
  tokenPollMs: 10_000, // A refused or missing relay token file is re-read this often (recovery < 30 s)
  tokenRetrySameMs: 300_000, // ...and the same refused bytes are tried again after this long
  daemonRetryMs: 2_000,
  homeClaimMs: 30_000, // agent homes are claimed this often, and when agents.json changes
  leaseRenewMs: 10_000, // channel leases (TTL 30 s) are renewed this often
};

// A wake-able sleep: a nudge or a daemon event cuts it short (and is remembered if nobody sleeps).
function makeWaker(sleep) {
  let cut = null;
  let pending = false;
  return {
    wake() {
      pending = true;
      cut?.();
    },
    wait(ms) {
      if (pending) {
        pending = false;
        return Promise.resolve();
      }
      return new Promise((resolve) => {
        cut = () => {
          pending = false;
          resolve();
        };
        sleep(ms).then(resolve);
      });
    },
  };
}

function checkApp(ctx) {
  const missing = missingGrants(ctx.daemon.permissions);
  if (missing.length > 0)
    throw new Fatal(
      "grants_missing",
      `the agent app lacks grants: ${missing.join(", ")}`,
      {
        hint: 'run "tightbeam relay enroll" to add them',
      },
    );
  const known = ctx.map.kv("app_id");
  if (known && known !== ctx.daemon.appId)
    throw new Fatal(
      "relay_app_changed",
      `the agent app changed (${known} -> ${ctx.daemon.appId}); proxies belong to the old app`,
      { hint: REPAIR, exitCode: EX_CONFIG },
    );
  ctx.map.setKv("app_id", ctx.daemon.appId);
}

function makeContext(options, host, waker) {
  const { stateRoot, log, sleep, config, signal, WebSocketImpl } = options;
  const ctx = {
    stateRoot,
    bootId: randomUUID(),
    host,
    hostId: host.host_id,
    log,
    sleep,
    config,
    signal,
    waker,
    WebSocketImpl,
    leaseMs: config.leaseMs,
    retryScale: config.retryScale,
    map: openConnectorMap(stateRoot, {
      log,
      idleCheckpoint: config.idleCheckpoint,
    }),
    peers: new Map(readPeers(stateRoot).map((p) => [p.host_id, p.label])),
    proxies: new Map(),
    subscribed: new Set(),
    dirty: new Set(),
    retries: new Map(),
    afterSeq: 0,
    ackedSeq: 0,
    headSeq: 0,
    parked: new Map(),
    blockedSince: new Map(),
    express: null,
    pacing: false,
    discover: false,
    lastPrune: Date.now(),
    link: null,
  };
  ctx.checkApp = () => checkApp(ctx);
  ctx.homes = createHomes(ctx);
  ctx.daemon = createDaemon({
    stateRoot,
    sleep,
    onEvent: (event, payload) => {
      if (event === "inbox.delivery" && payload?.endpoint_id)
        ctx.dirty.add(payload.endpoint_id);
      waker.wake();
    },
  });
  return ctx;
}

/**
 * @returns {Promise<void>} resolves when `signal` aborts; rejects with a Fatal (exitCode, hint).
 */
export async function runConnector({
  stateRoot,
  log = defaultLog,
  signal = new AbortController().signal,
  WebSocketImpl = globalThis.WebSocket,
  sleep = sleepMs,
  config: overrides = {},
}) {
  const host = readHost(stateRoot);
  if (!host)
    throw new Fatal("not_enrolled", "this install is not enrolled", {
      hint: 'run "tightbeam relay enroll"',
    });
  logStateFsCheck({
    log: (level, entry) => log({ level, ...entry }),
    stateDir: stateRoot,
  });
  const waker = makeWaker(sleep);
  const config = { ...DEFAULTS, ...overrides };
  const ctx = makeContext(
    { stateRoot, log, sleep, config, signal, WebSocketImpl },
    host,
    waker,
  );
  signal.addEventListener("abort", () => waker.wake());
  try {
    await waitForDaemon(ctx.daemon, {
      log,
      sleep,
      signal,
      retryMs: config.daemonRetryMs,
    });
    checkApp(ctx);
    log({
      event: "relay_connector_start",
      status: "ok",
      params: { host_id: host.host_id, label: host.label },
    });
    await reconnectLoop(ctx);
  } finally {
    await ctx.homes.shutdown().catch((error) =>
      log({
        event: "relay_homes_shutdown_failed",
        status: "warn",
        result: { message: error.message },
      }),
    );
    ctx.homes.close();
    ctx.link?.close();
    await ctx.daemon.close();
    ctx.map.close();
  }
}

const defaultLog = (entry) =>
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), ...entry })}\n`,
  );

// Operator override: TLDR_RELAY_CATCHUP_DUTY in (0, 1). Anything else is ignored and logged.
export function envConfig(env) {
  const raw = env.TLDR_RELAY_CATCHUP_DUTY;
  if (raw === undefined) return {};
  const duty = Number(raw);
  const ok = duty > 0 && duty < 1;
  defaultLog({
    event: "relay_connector_config_override",
    status: ok ? "ok" : "ignored",
    params: { key: "catchupDuty", value: String(raw).slice(0, 20) },
  });
  return ok ? { catchupDuty: duty } : {};
}

export async function main() {
  const controller = new AbortController();
  for (const sig of ["SIGTERM", "SIGINT"])
    process.on(sig, () => controller.abort());
  try {
    await runConnector({
      stateRoot: resolveStateRoot(),
      signal: controller.signal,
      config: envConfig(process.env),
    });
  } catch (error) {
    defaultLog({
      event: "relay_connector_fatal",
      status: "error",
      result: {
        code: error.code ?? "error",
        message: error.message,
        hint: error.hint,
      },
      stack: error.stack,
    });
    process.exitCode = error instanceof Fatal ? error.exitCode : 1;
  }
}

if (process.argv[1] && basename(process.argv[1]) === "relay_connector.mjs")
  await main();
