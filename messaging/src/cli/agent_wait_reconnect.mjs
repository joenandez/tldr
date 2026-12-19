// Keeps `agent wait` alive across a daemon restart (every tldr install restarts it, ac-jfv.333).
// The wait's link to the daemon is replaced in place; its actionId, journal and deadline carry on.
import {
  BACKOFF_START_MS,
  isDisconnect,
  nextBackoff,
} from "./daemon_disconnect.mjs";

// An install that rolls back under load can keep the daemon down for minutes. Past this the wait says so and ends.
export const RECONNECT_GRACE_MS = 10 * 60_000;

export async function closeQuietly(client) {
  try {
    await client.close?.();
  } catch {
    // A connection that is already gone has nothing left to close.
  }
}

function daemonUnreachable(lostMs, error) {
  return Object.assign(
    new Error(
      `the Tightbeam daemon has been unreachable for ${Math.round(lostMs / 1000)} s since this wait lost its connection; check it with tldr-agents status, then wait again`,
    ),
    { code: "daemon_unreachable", cause: error },
  );
}

/** True when the wait itself is over (cancelled or out of time), so a reconnect should stop. */
function waitOver({ signal, started, timeoutMs, now }) {
  return signal.aborted || timeoutMs - (now() - started) <= 0;
}

/** Races a request against a cancel and the time left: { value }, { cancelled } or { timed_out }. */
export function waitForRequest(request, signal, remaining) {
  if (!signal) return request;
  if (signal.aborted) return Promise.resolve({ cancelled: true });
  let timer;
  let onAbort;
  const stopped = new Promise((resolve) => {
    onAbort = () => resolve({ cancelled: true });
    signal.addEventListener("abort", onAbort, { once: true });
    timer = setTimeout(() => resolve({ timed_out: true }), remaining);
  });
  return Promise.race([request.then((value) => ({ value })), stopped]).finally(
    () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
    },
  );
}

/**
 * One reconnect attempt, bounded by a cancel and the time left (a daemon can accept and then stall the
 * handshake): the new client, or null when the daemon is still down or the wait ended first. Any other failure throws.
 */
async function attempt(reconnect, { signal, remaining }) {
  const pending = Promise.resolve()
    .then(reconnect)
    .catch((error) => {
      if (!isDisconnect(error)) throw error;
      return null;
    });
  const raced = await waitForRequest(pending, signal, remaining);
  // A client that connects after the wait ended is closed, never leaked.
  if (!raced.value)
    pending.then(
      (late) => late && closeQuietly(late),
      () => {},
    );
  return raced.value ?? null;
}

/**
 * Replaces link.client after a lost connection, backing off until it connects, the wait's own deadline
 * or a cancel ends the wait (resolves; the caller's next pass finishes it), or the grace runs out (throws).
 */
export async function reconnectLink(link, options, lost) {
  const { started, timeoutMs, now, sleep, signal, reconnect, log } = options;
  // The outage and its backoff span reconnects until a poll succeeds: a daemon that accepts a
  // handshake and then drops every poll still runs out the grace (see pollSucceeded).
  link.lostAt ??= now();
  link.delay ??= BACKOFF_START_MS;
  const { lostAt } = link;
  log({
    event: "agent_wait.disconnected",
    result: { code: lost?.code ?? "error" },
    status: "reconnecting",
  });
  await closeQuietly(link.client);
  while (!waitOver(options)) {
    if (now() - lostAt >= RECONNECT_GRACE_MS) {
      log({
        event: "agent_wait.reconnect",
        status: "gave_up",
        latency: now() - lostAt,
      });
      throw daemonUnreachable(now() - lostAt, lost);
    }
    // eslint-disable-next-line no-await-in-loop -- bounded backoff between attempts
    await sleep(signal, Math.min(link.delay, timeoutMs - (now() - started)));
    link.delay = nextBackoff(link.delay);
    if (waitOver(options)) return;
    // eslint-disable-next-line no-await-in-loop -- each attempt waits for the one before it
    const client = await attempt(reconnect, {
      signal,
      remaining: timeoutMs - (now() - started),
    });
    if (client) {
      link.client = client;
      log({
        event: "agent_wait.reconnect",
        status: "ok",
        latency: now() - lostAt,
      });
      return;
    }
  }
}

/** A poll the daemon answered ends the outage: the next loss starts a fresh grace and backoff. */
export function pollSucceeded(link) {
  link.lostAt = undefined;
  link.delay = undefined;
}

/** Runs one poll pass; a lost connection becomes { lost } when the wait can reconnect, else it throws. */
export async function guardedStep(step, reconnect) {
  try {
    return { result: await step() };
  } catch (error) {
    if (!reconnect || !isDisconnect(error)) throw error;
    return { lost: error };
  }
}
