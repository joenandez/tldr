// One Tightbeam request as an app, in this process, over a daemon connection the process keeps: the
// first call connects and handshakes with the app credentials, later calls send one op.
// The CLI path (libexec/tightbeam -> component-dispatch) hashes
// the 52 MB runtime and runs plutil before Node on every call: 0.2 s typical, seconds at load
// Socket I/O is async, so the daemon's main thread stays free.
// Why the connection is kept: accept, handshake and op each wait for a turn of the daemon's event
// loop, and one turn can take many seconds under load, so a connection per call paid it three times.
// The result has the CLI's --json envelope, so callers read it the same way.
import { connect } from "../../messaging/src/client/client.mjs";
import { resolveStateRoot } from "../../messaging/src/protocol/state_root_location.mjs";
import { daemonNotRunning } from "./tightbeam_channel_runtime.mjs";

const DEFAULT_TIMEOUT_MS = 30_000;

// A live daemon that refused through the whole retry is busy, not stopped.
const isConnectError = (error) =>
  ["ENOENT", "ECONNREFUSED", "EAGAIN"].includes(error?.code) &&
  error?.syscall === "connect" &&
  !error?.daemon_alive;

// The daemon gave no answer: a deadline, a lost connection, a refused connect. That says nothing about
// the owner, route or authority a caller holds, so it keeps them.
const BUSY_CODES = [
  "TIGHTBEAM_REQUEST_TIMEOUT",
  "connection_closed",
  "ECONNREFUSED",
  "ECONNRESET",
  "EAGAIN",
  "EPIPE",
];
// Up but not answering: worth asking again at once. A stopped daemon (TIGHTBEAM_UNAVAILABLE) is not.
export const daemonBusy = (result) => BUSY_CODES.includes(result?.error?.code);
export const noAnswer = (result) =>
  daemonBusy(result) || result?.error?.code === "TIGHTBEAM_UNAVAILABLE";

// The connect retry ends this long before the request deadline, so the two never race.
const CONNECT_RETRY_MARGIN_MS = 1_000;

function envelopeOf(error) {
  if (isConnectError(error)) return daemonNotRunning();
  return {
    ok: false,
    data: null,
    error: {
      code:
        typeof error?.code === "string"
          ? error.code
          : "TIGHTBEAM_OPERATION_FAILED",
      message: String(error?.message ?? error),
    },
  };
}

function timeoutError(op, timeoutMs) {
  return Object.assign(
    new Error(`Tightbeam ${op} did not answer within ${timeoutMs} ms`),
    {
      code: "TIGHTBEAM_REQUEST_TIMEOUT",
    },
  );
}

// One link per state root and app identity.
// shortcut: a link of replaced credentials stays open, idle, until this process or the daemon ends
const links = new Map();

function dropLink(link) {
  if (links.get(link.key) === link) links.delete(link.key);
  link.client?.destroy();
}

function openLink(key, { identity, stateRoot, connectImpl, budgetMs }) {
  const link = { key, client: null };
  links.set(key, link);
  // Shared by every call that needs it, and not cut by one caller's deadline: the next call then
  // finds the connection made instead of starting over.
  link.ready = (async () => {
    const client = await connectImpl(stateRoot, { retryBudgetMs: budgetMs });
    link.client = client;
    client.unref?.(); // an idle link never holds a short-lived process open; a call's timer does
    client.whenClosed?.then(() => dropLink(link));
    await client.handshake({
      appId: identity.app_id,
      credential: { kind: "app", app_secret: identity.app_secret },
    });
    return client;
  })();
  link.ready.catch(() => dropLink(link));
  return link;
}

// The link's client. A failed connect is tried again while this call has time, when the daemon is
// alive or when another call opened the link: that call's retry budget may have been shorter.
async function connectedClient(key, options, deadlineAt) {
  for (;;) {
    const budgetMs = Math.max(
      0,
      deadlineAt - Date.now() - CONNECT_RETRY_MARGIN_MS,
    );
    const shared = links.get(key);
    const link = shared ?? openLink(key, { ...options, budgetMs });
    try {
      // eslint-disable-next-line no-await-in-loop -- one connect at a time
      return await link.ready;
    } catch (error) {
      if (budgetMs === 0 || !(shared || error?.daemon_alive)) throw error;
    }
  }
}

// A claim granted in time whose answer came too late: nobody will send it, so hand it back at once
// instead of leaving the delivery held for its lease. Nothing was sent: the attempt does not count.
async function releaseLateClaim(client, { delivery_id, token }) {
  let status = "ok";
  let code;
  try {
    await client.request("delivery.release", {
      delivery_id,
      token,
      outcome: "aborted_unsent",
    });
  } catch (error) {
    status = "error";
    code = error?.code ?? String(error?.message ?? error);
  }
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level: "warn", event: "tightbeam_late_claim_released", params: { delivery_id }, result: { code }, status })}\n`,
  );
}

// A claim says when its caller stops waiting, and the daemon refuses it after that. A stalled daemon
// reads its queue late and in order: without this the dead claim took the delivery and the live
// claim behind it read as idle.
const withDeadline = (op, payload, deadlineAt) =>
  op === "delivery.claim" ? { ...payload, answer_by: deadlineAt } : payload;

export async function requestAsApp({
  identity,
  op,
  payload,
  timeoutMs = DEFAULT_TIMEOUT_MS,
  stateRoot = resolveStateRoot(),
  connectImpl = connect,
}) {
  const key = JSON.stringify([stateRoot, identity.app_id, identity.app_secret]);
  let timer;
  let expired = false;
  const deadlineAt = Date.now() + timeoutMs;
  const call = (async () => {
    const client = await connectedClient(
      key,
      { identity, stateRoot, connectImpl },
      deadlineAt,
    );
    if (expired) throw timeoutError(op, timeoutMs); // connected after the deadline: start nothing
    const result = await client
      .request(op, withDeadline(op, payload, deadlineAt))
      .catch((error) => {
        // Refused as late while this call still waits (the clock stepped): not an idle queue.
        const late =
          op === "delivery.claim" &&
          error?.code === "claim_held" &&
          Date.now() >= deadlineAt;
        throw late ? timeoutError(op, timeoutMs) : error;
      });
    if (expired && op === "delivery.claim" && result?.token)
      await releaseLateClaim(client, result);
    return result;
  })();
  call.catch(() => {}); // past the deadline nobody waits for it
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => {
      expired = true;
      reject(timeoutError(op, timeoutMs));
    }, timeoutMs);
  });
  try {
    return {
      ok: true,
      data: null,
      result: await Promise.race([call, deadline]),
    };
  } catch (error) {
    return envelopeOf(error);
  } finally {
    clearTimeout(timer);
  }
}

// The `request` a channel takes (identity, op, payload, options): `options.timeoutMs` bounds the
// call (the CLI path's kill); killGroup has no meaning here. Slack and email share it.
export const inProcessRequest = (...[identity, op, payload, options]) =>
  requestAsApp({ identity, op, payload, timeoutMs: options?.timeoutMs });
