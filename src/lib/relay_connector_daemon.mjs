/* eslint-disable no-await-in-loop -- daemon retries run one after the other by design */
// The connector's seat at the Tightbeam daemon: client API only, authenticated as the agent app
// (hook-app.json). The connector never starts or bootstraps the daemon (systemd does); it waits for a
// handshake that offers delivery.claim-effect.v1. At most 25 calls run before the loop yields.
import { connect } from "../../messaging/src/client/client.mjs";
import { readHookCredentials } from "../../messaging/src/cli/hook_credentials.mjs";

export const REQUIRED_CAPABILITY = "delivery.claim-effect.v1";
export const CALLS_PER_TICK = 25;
export const RETRY_MS = 2_000;
const LOG_QUIET_MS = 60_000;
const YIELD_MS = 10;

// Grants the connector needs (relay_enroll.mjs adds the relay ones; bootstrap the rest).
const NEEDED = [
  ["register_endpoints", "relay"],
  ["send_as_principal", "relay"],
  ["consume_outbound_requests", null],
  ["read_inbox", null],
  ["acknowledge_delivery", null],
  ["manage_obligations", null],
];

export const sleepMs = (ms) =>
  new Promise((resolve) => setTimeout(resolve, ms));

export function missingGrants(permissions = []) {
  return NEEDED.filter(([name, authority]) => {
    const grant = permissions.find((g) => g.permission === name);
    return (
      !grant || (authority && !grant.allowed_authorities?.includes(authority))
    );
  }).map(([name, authority]) => (authority ? `${name}:${authority}` : name));
}

// A daemon that is down, restarting or cut mid-call: the caller retries, nothing is lost.
export function isDaemonDown(error) {
  return (
    [
      "ENOENT",
      "ECONNREFUSED",
      "EAGAIN",
      "EPIPE",
      "ECONNRESET",
      "connection_closed",
    ].includes(error?.code) || error?.message === "client is not connected"
  );
}

export function createDaemon({ stateRoot, sleep = sleepMs, onEvent }) {
  let client = null;
  let used = 0;
  const daemon = {
    pauses: 0,
    appId: null,
    permissions: [],
    get connected() {
      return client !== null;
    },
    async open() {
      const credentials = readHookCredentials(stateRoot);
      if (!credentials) {
        throw Object.assign(
          new Error('no agent app here; run "tightbeam bootstrap" first'),
          {
            code: "not_bootstrapped",
          },
        );
      }
      const next = await connect(stateRoot, { onEvent });
      try {
        const hello = await next.handshake({
          appId: credentials.app_id,
          credential: { kind: "app", app_secret: credentials.app_secret },
        });
        if (!next.capabilities?.includes(REQUIRED_CAPABILITY)) {
          throw Object.assign(
            new Error(`daemon lacks ${REQUIRED_CAPABILITY}`),
            {
              code: "capability_missing",
            },
          );
        }
        daemon.appId = hello.app_id;
        daemon.permissions = hello.permissions ?? [];
      } catch (error) {
        next.destroy();
        throw error;
      }
      client = next;
    },
    // Every daemon call passes here: after CALLS_PER_TICK the loop yields so the daemon's
    // synchronous database is never monopolised.
    async request(op, payload) {
      if (!client)
        throw Object.assign(new Error("client is not connected"), {
          code: "connection_closed",
        });
      if (++used > CALLS_PER_TICK) {
        used = 1;
        daemon.pauses += 1;
        await new Promise((resolve) => setImmediate(resolve));
        await sleep(YIELD_MS);
      }
      try {
        return await client.request(op, payload);
      } catch (error) {
        if (isDaemonDown(error)) daemon.drop();
        throw error;
      }
    },
    drop() {
      client?.destroy();
      client = null;
    },
    close: async () => {
      await client?.close().catch(() => {});
      client = null;
    },
  };
  return daemon;
}

const waitLog = (log, state, error) => {
  if (Date.now() - state.lastLogged < LOG_QUIET_MS) return;
  state.lastLogged = Date.now();
  log({
    event: "relay_connector_daemon_wait",
    status: "waiting",
    result: { code: error.code ?? "error", message: error.message },
  });
};

// Blocks until the daemon answers with the capability. Retries every RETRY_MS, logs once a minute.
export async function waitForDaemon(
  daemon,
  { log, sleep = sleepMs, signal, retryMs = RETRY_MS, onWait = null },
) {
  const state = { lastLogged: 0 };
  for (;;) {
    try {
      await daemon.open();
      log({
        event: "relay_connector_daemon_ready",
        status: "ok",
        result: { app_id: daemon.appId },
      });
      return;
    } catch (error) {
      if (error.code === "not_bootstrapped") throw error;
      waitLog(log, state, error);
    }
    if (signal?.aborted)
      throw Object.assign(new Error("aborted"), { code: "aborted" });
    // acad-43: the relay link has duties that do not need the daemon (channel leases, home claims).
    await onWait?.();
    await sleep(retryMs);
  }
}
