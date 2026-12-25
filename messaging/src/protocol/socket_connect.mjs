// One connect to the daemon socket for every client path (CLI, hooks, bootstrap, doctor, in-process).
// A live daemon whose event loop lags stops accepting; once its accept queue is full (macOS caps it at
// kern.ipc.somaxconn, 128) the kernel refuses new connects (ECONNREFUSED; EAGAIN on Linux). That is
// load, not death, so while daemon.lock names a live pid the connect retries with backoff inside a
// bounded budget. A dead or missing pid fails at once, as before.
// Imports nothing from src/daemon/ or src/cli/: src/client/ and src/cli/ both use it.
import fs from "node:fs";
import net from "node:net";
import path from "node:path";

import { lockHolderLiveRecent, readDaemonLock } from "./daemon_identity.mjs";
import { boundRuntimeSocket } from "./daemon_socket_path.mjs";

// A stale positive only costs a few extra connect retries; it never authorizes a signal.
const CONNECT_POSITIVE_TTL_MS = 2_000;

export const REFUSED_RETRY_BUDGET_MS = 10_000;
const RETRYABLE_CODES = new Set(["ECONNREFUSED", "EAGAIN"]);
const FIRST_BACKOFF_MS = 50;
const MAX_BACKOFF_MS = 1_000;
const LOG_FILE = "client-connect.log";
const LOG_MAX_BYTES = 256 * 1024;

// One retry pool per process for callers that pass no budget (CLI verbs, hooks, bootstrap: each a
// short-lived process), so a hook's several connects together stay inside its 30 s hook timeout.
// shortcut: a long-lived process that uses the default budget loses retries once the pool is
// spent; such callers pass their own budgetMs (in-process requests do).
let processPoolMs = REFUSED_RETRY_BUDGET_MS;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** True when `pid` is a positive integer naming a live process (EPERM: alive, another user's). */
export function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err.code === "EPERM";
  }
}

/** True when <stateRoot>/daemon.lock names a live pid that is still the daemon that wrote it (not a reused pid). */
export const daemonLockPidAlive = (stateRoot) =>
  lockHolderLiveRecent(readDaemonLock(stateRoot), stateRoot, {
    ttlMs: CONNECT_POSITIVE_TTL_MS,
  });

// Resolves { socket } or { error }: never rejects.
function connectOnce(socketPath) {
  return new Promise((resolve) => {
    const socket = net.connect({ path: socketPath });
    const onError = (error) => {
      socket.removeListener("connect", onConnect);
      resolve({ error });
    };
    const onConnect = () => {
      socket.removeListener("error", onError);
      resolve({ socket });
    };
    socket.once("error", onError);
    socket.once("connect", onConnect);
  });
}

// A runtime socket bound for this state root (tmpfs, never lazy) wins; any failure there
// falls back to the legacy path, so a daemon from before B, or one that could not bind it, still answers.
async function connectPreferred(socketPath) {
  const runtime = boundRuntimeSocket(socketPath);
  if (runtime) {
    const result = await connectOnce(runtime);
    if (result.socket) return result;
  }
  return connectOnce(socketPath);
}

// The boundary line goes to a state-root file, never stderr: hooks that exit 2 hand their stderr
// to the model. Only when the file cannot be written does it fall back to stderr.
function logToStateRoot(stateRoot, fields) {
  const line = `${JSON.stringify({ ts: new Date().toISOString(), pid: process.pid, level: fields.status === "connected" ? "info" : "warn", ...fields })}\n`;
  const file = path.join(stateRoot, LOG_FILE);
  try {
    if (fs.statSync(file, { throwIfNoEntry: false })?.size > LOG_MAX_BYTES)
      fs.renameSync(file, `${file}.1`);
    fs.appendFileSync(file, line, { mode: 0o600 });
  } catch (error) {
    process.stderr.write(
      `client-connect log unwritable (${error.code ?? error.message}): ${line}`,
    );
  }
}

const retryable = (error, stateRoot, remainingMs) =>
  RETRYABLE_CODES.has(error?.code) &&
  remainingMs > 0 &&
  daemonLockPidAlive(stateRoot);

function retryStatus(result, stateRoot) {
  if (result.socket) return "connected";
  return daemonLockPidAlive(stateRoot) ? "budget_spent" : "daemon_down";
}

/**
 * Resolves with a connected socket. Retries a refused connect while the daemon pid lives, until
 * `budgetMs` has passed (`pooled`, the default without a budget: also capped by what is left of this
 * process's pool); then rejects with the last connect error. One log line per call, and only
 * when the call retried (a dead daemon on the first try is the caller's normal start-it path).
 */
export async function connectDaemonSocket(
  socketPath,
  {
    stateRoot = path.dirname(socketPath),
    budgetMs,
    pooled = budgetMs === undefined,
    log = (fields) => logToStateRoot(stateRoot, fields),
  } = {},
) {
  const budget = pooled
    ? Math.min(budgetMs ?? Infinity, processPoolMs)
    : budgetMs;
  const started = Date.now();
  const remaining = () => started + budget - Date.now();
  let attempts = 1;
  let backoff = FIRST_BACKOFF_MS;
  let result = await connectPreferred(socketPath);
  while (result.error && retryable(result.error, stateRoot, remaining())) {
    // eslint-disable-next-line no-await-in-loop -- bounded backoff between attempts
    await sleep(Math.min(backoff, remaining()));
    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
    attempts += 1;
    // eslint-disable-next-line no-await-in-loop -- each attempt waits for the one before it
    result = await connectPreferred(socketPath);
  }
  if (pooled && attempts > 1)
    processPoolMs = Math.max(0, processPoolMs - (Date.now() - started));
  if (attempts > 1) {
    log({
      event: "daemon_connect_retried",
      status: retryStatus(result, stateRoot),
      code: result.error?.code,
      attempts,
      latency_ms: Date.now() - started,
    });
  }
  // A live daemon that refused past the budget is busy, not down: callers must not report it as stopped.
  if (result.error && attempts > 1 && daemonLockPidAlive(stateRoot))
    result.error.daemon_alive = true;
  if (result.error) throw result.error;
  return result.socket;
}
