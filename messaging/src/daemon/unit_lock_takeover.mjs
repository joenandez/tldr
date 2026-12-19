// A daemon run by its systemd unit must not crash-loop behind a leftover detached daemon that holds
// the lock (an old-plugin hook, a `sudo -u` fallback, a pre-unit daemon): the unit would restart
// node every few seconds forever (acad-35 M4). Only the unit takes over, so two daemons can never
// keep evicting each other. "The unit" is the `--supervised` argument of the unit's ExecStart, not
// INVOCATION_ID: every child of the unit inherits that variable, so a fallback daemon spawned by a
// hook in a woken session would otherwise evict the unit's daemon and be evicted back, in a loop.
// The holder is signalled only when it is verified as a tightbeam-daemon for this root; an
// unverified pid is never touched.
import { DAEMON_EXIT_TIMEOUT_S } from "../protocol/daemon_stop_policy.mjs";
import { liveDaemonLockPid } from "../protocol/daemon_identity.mjs";

// The holder is signalled only when daemon.lock names it and its identity is proven (never on unreadable).
const isTightbeamDaemon = (pid, stateRoot) =>
  liveDaemonLockPid(stateRoot) === pid;

const POLL_MS = 100;
// A holder gets its own graceful-stop budget (the unit's TimeoutStopSec). The unit's startup
// self-check allows 30 s from the unit start, so a slow takeover (this, at most) plus the new
// daemon's start must stay well inside it: 15 s + a start of a second or two. Past this the unit's
// daemon exits and systemd restarts it, as for any crash.
export const TAKEOVER_WAIT_MS = DAEMON_EXIT_TIMEOUT_S * 1000;

const pidAlive = (pid) => {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error.code === "EPERM";
  }
};

const logDefault = (fields) =>
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level: "warn", event: "unit_lock_takeover", ...fields })}\n`,
  );

// The verdict, logged once and only under the unit (elsewhere a held lock is the normal refusal).
function settle({ supervised, pid, log }, took, reason) {
  if (supervised) log({ pid: pid ?? null, took, reason });
  return { took, reason };
}

/** SIGTERM the verified holder and wait for it to exit. Resolves { took, reason }; logs the decision once, under the unit only. */
export async function takeOverLockHolder({
  stateRoot,
  pid,
  supervised = false,
  isDaemon = isTightbeamDaemon,
  kill = (target, signal) => process.kill(target, signal),
  alive = pidAlive,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  timeoutMs = TAKEOVER_WAIT_MS,
  log = logDefault,
}) {
  const done = (took, reason) => settle({ supervised, pid, log }, took, reason);
  const refused = [
    ["not_under_unit", () => !supervised],
    [
      "no_holder_pid",
      () => !Number.isInteger(pid) || pid <= 0 || pid === process.pid,
    ],
    ["holder_unverified", () => !isDaemon(pid, stateRoot)],
  ].find(([, refuse]) => refuse())?.[0];
  if (refused) return done(false, refused);
  try {
    kill(pid, "SIGTERM");
  } catch (error) {
    return done(false, `signal_failed_${error.code ?? "unknown"}`);
  }
  const deadline = Date.now() + timeoutMs;
  while (alive(pid) && Date.now() < deadline) {
    // eslint-disable-next-line no-await-in-loop -- a poll: each check waits for the previous.
    await sleep(POLL_MS);
  }
  const gone = !alive(pid);
  return done(gone, gone ? "holder_exited" : "holder_still_alive");
}

/** Start the daemon; under its unit, replace a verified leftover lock holder once and start again. */
export async function startWithTakeover(
  start,
  stateRoot,
  { supervised = false, takeOver = takeOverLockHolder } = {},
) {
  try {
    return await start({ stateRoot });
  } catch (err) {
    if (err.code !== "DAEMON_LOCK_HELD") throw err;
    const { took } = await takeOver({ stateRoot, pid: err.pid, supervised });
    if (!took) throw err;
    return start({ stateRoot });
  }
}
