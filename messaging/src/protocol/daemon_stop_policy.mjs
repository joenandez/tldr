// How long a stopping Tightbeam daemon may take, and every bound derived from it (ac-498gc). One
// owner, so the daemon, its launchd job and the install switch never disagree:
//   - the daemon's graceful stop waits for in-flight reconcile passes at most DAEMON_DRAIN_DEADLINE_MS
//     (messaging/src/daemon/daemon.mjs). A pass is re-runnable work: the next daemon redoes it.
//     Under load a pass ran p90 54 s, max 93 s (2026-11-29), so an unbounded drain was the norm;
//   - the launchd job's ExitTimeOut (messaging/src/cli/daemon_launchd.mjs) is that deadline plus
//     DAEMON_EXIT_MARGIN_MS for the rest of the stop: close the socket, release daemon.lock, flush
//     the log, and a late SIGTERM handler on a lagging event loop. Without ExitTimeOut launchd
//     SIGKILLs a booted-out job ~5 s after SIGTERM (probe, 2026-11-29), inside a normal drain;
//   - the install switch (scripts/lib/local_tightbeam_daemon.mjs) waits ExitTimeOut plus
//     SWITCH_OBSERVE_MARGIN_MS for the old daemon to be gone: launchd's SIGKILL and its reaping,
//     and the switch's own poll and process listing on a loaded host. Its launchctl calls get the
//     same budget: a bootout returns before the job exits, so it never needs more.

export const DAEMON_DRAIN_DEADLINE_MS = 10_000;
export const DAEMON_EXIT_MARGIN_MS = 5_000;
// launchd's ExitTimeOut is whole seconds.
export const DAEMON_EXIT_TIMEOUT_S = Math.ceil(
  (DAEMON_DRAIN_DEADLINE_MS + DAEMON_EXIT_MARGIN_MS) / 1000,
);
export const SWITCH_OBSERVE_MARGIN_MS = 5_000;
export const SWITCH_STOP_TIMEOUT_MS =
  DAEMON_EXIT_TIMEOUT_S * 1000 + SWITCH_OBSERVE_MARGIN_MS;
