// The daemon serves every session, so it must not run at the priority of whichever client found it
// down (ac-jfv.254). Agent sessions run at nice 5; at load 315-333 a nice-5 loop got 2.2-2.6x less
// CPU and ~10x the p99 event-loop lag of a launchd ProcessType=Interactive job, and that starvation
// was the reply post hop. A process cannot lower its own nice without root; launchd starts its jobs
// at nice 0, and Interactive is its only unthrottled ProcessType (ac-jfv.121). So on macOS the
// daemon for the account's real state root starts as a launchd job. Test worlds and fresh-HOME runs
// (any other root) never touch launchd. The caller falls back to its own spawn on any failure here.
//
// ensureDaemon never boots out or kills anything, so concurrent clients cannot stop a daemon that
// another just started: a loaded job is kickstarted (a no-op while it runs or starts), and a
// missing one is bootstrapped (a second bootstrap fails and reads as the other client's). The job
// definition (release, env) is replaced only where the daemon is meant to stop: the install's
// daemon switch (scripts/lib/local_tightbeam_daemon.mjs) and uninstall boot it out. KeepAlive is
// false, as a spawned daemon has no restarter either: after a crash the next client kickstarts it.
// The spawn fallback still relies on daemon.lock (ac-0j860).
import fs from "node:fs";
import path from "node:path";
import { spawn, spawnSync } from "node:child_process";

import { DAEMON_EXIT_TIMEOUT_S } from "../protocol/daemon_stop_policy.mjs";
import { defaultStateRoot } from "../protocol/state_root_location.mjs";
import {
  accountHome,
  startDaemonWithSystemd,
  systemdApplies,
} from "./daemon_systemd.mjs";

export const DAEMON_LAUNCHD_LABEL = "ai.tldr-agent.tightbeam";
export const DAEMON_PLIST_NAME = "daemon-launchd.plist";
const LAUNCHCTL = "/bin/launchctl";
// A client's start (ensureDaemon) bound per call; the install switch passes its own (ac-498gc).
const LAUNCHCTL_TIMEOUT_MS = 3_000;
// launchctl print's exit status for a service that is not loaded.
const NOT_LOADED = 113;
// launchd's default soft limit is 256 files; every client connection is one, so give the daemon
// what a login shell gets (kern.maxfilesperproc is far above this).
export const DAEMON_OPEN_FILES = 10_240;

// The account's home comes from the password database, not HOME: a test world that sets HOME to a
// temp dir has a different root and never gets a launchd job.
export function launchdApplies(
  stateRoot,
  { platform = process.platform, home = accountHome() } = {},
) {
  return (
    platform === "darwin" &&
    Boolean(home) &&
    path.resolve(stateRoot) === defaultStateRoot(home)
  );
}

const xml = (value) =>
  String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");

export function daemonPlist({
  nodePath,
  daemonBin,
  stateRoot,
  env,
  label = DAEMON_LAUNCHD_LABEL,
}) {
  const args = [nodePath, daemonBin, "--state-root", stateRoot]
    .map((arg) => `<string>${xml(arg)}</string>`)
    .join("");
  const vars = Object.entries(env)
    .filter(([, value]) => value !== undefined)
    .map(
      ([name, value]) =>
        `<key>${xml(name)}</key><string>${xml(value)}</string>`,
    )
    .join("");
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>${xml(label)}</string>
<key>ProgramArguments</key><array>${args}</array>
<key>EnvironmentVariables</key><dict>${vars}</dict>
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><false/>
<key>ExitTimeOut</key><integer>${DAEMON_EXIT_TIMEOUT_S}</integer>
<key>ProcessType</key><string>Interactive</string>
<key>AbandonProcessGroup</key><true/>
<key>SoftResourceLimits</key><dict><key>NumberOfFiles</key><integer>${DAEMON_OPEN_FILES}</integer></dict>
</dict></plist>
`;
}

// `until` is the caller's start budget: launchctl never eats the time ensureDaemon polls in.
// `perCallMs` bounds one call: the client start's 3 s, or the install switch's own budget.
function launchctl(
  args,
  run,
  { until = Infinity, perCallMs = LAUNCHCTL_TIMEOUT_MS } = {},
) {
  // spawnSync takes whole milliseconds only.
  const timeout = Math.floor(Math.min(perCallMs, until - Date.now()));
  if (timeout <= 0)
    return { ok: false, status: null, output: "", error: "BUDGET_SPENT" };
  const result = run(LAUNCHCTL, args, { encoding: "utf8", timeout });
  const text = `${result.stdout ?? ""}${result.stderr ?? ""}`;
  // `text` is parsed, never logged; `output` is the short slice that failures log.
  return {
    ok: result.status === 0,
    status: result.status ?? null,
    text,
    output: text.trim().slice(0, 300),
    error: result.error?.code ?? null,
  };
}

function failed(step, result) {
  return {
    started: false,
    reason: `${step}_failed`,
    status: result.status,
    error: result.error,
    output: result.output,
  };
}

const isRunning = (printed) =>
  printed.ok && /^\s*state = running$/m.test(printed.text);

// Atomic and owner-only: the plist holds the daemon's env. Returns a failure, or null.
function writePlist(plistPath, plist) {
  const temp = `${plistPath}.${process.pid}.tmp`;
  try {
    fs.writeFileSync(temp, plist, { mode: 0o600 });
    fs.renameSync(temp, plistPath);
    return null;
  } catch (error) {
    fs.rmSync(temp, { force: true });
    return {
      started: false,
      reason: "plist_write_failed",
      error: error.code ?? String(error),
    };
  }
}

// A failed bootstrap whose job is now loaded lost a race to another client (launchctl exits 5):
// that daemon is starting, and a spawned one could win the lock at this caller's nice.
function bootstrapJob({ uid, target, plistPath, until }, run) {
  const bootstrap = launchctl(["bootstrap", `gui/${uid}`, plistPath], run, {
    until,
  });
  if (bootstrap.ok) return { started: true, how: "bootstrapped" };
  return launchctl(["print", target], run, { until }).ok
    ? { started: true, how: "bootstrapped_by_another" }
    : failed("bootstrap", bootstrap);
}

// Loaded: start it unless it runs. kickstart without -k never stops a running or starting daemon.
function kickstartJob(target, run, until) {
  const kick = launchctl(["kickstart", target], run, { until });
  return kick.ok
    ? { started: true, how: "kickstarted" }
    : failed("kickstart", kick);
}

// Not loaded: write the definition and bootstrap it.
function loadJob({
  stateRoot,
  nodePath,
  daemonBin,
  env,
  uid,
  run,
  label,
  target,
  until,
}) {
  const plistPath = path.join(stateRoot, DAEMON_PLIST_NAME);
  return (
    writePlist(
      plistPath,
      daemonPlist({ nodePath, daemonBin, stateRoot, env, label }),
    ) ?? bootstrapJob({ uid, target, plistPath, until }, run)
  );
}

/**
 * Start the daemon as the launchd job. Returns { started: true, how } when launchd runs or now
 * starts it, else { started: false, reason, ... } for the caller's spawn fallback. The plist is
 * written into the root, which the daemon creates and locks down (0700): with no root yet the
 * first start is a spawn.
 */
export function startDaemonWithLaunchd({
  stateRoot,
  nodePath,
  daemonBin,
  env,
  budgetMs = Infinity,
  uid = process.getuid(),
  run = spawnSync,
  label = DAEMON_LAUNCHD_LABEL,
}) {
  if (!fs.existsSync(stateRoot))
    return { started: false, reason: "no_state_root" };
  const until = Date.now() + budgetMs;
  const target = `gui/${uid}/${label}`;
  const printed = launchctl(["print", target], run, { until });
  if (printed.ok)
    return isRunning(printed)
      ? { started: true, how: "already_running" }
      : kickstartJob(target, run, until);
  return printed.status === NOT_LOADED
    ? loadJob({
        stateRoot,
        nodePath,
        daemonBin,
        env,
        uid,
        run,
        label,
        target,
        until,
      })
    : failed("print", printed);
}

function spawnDaemon(stateRoot, { nodePath, daemonBin, env }) {
  const child = spawn(nodePath, [daemonBin, "--state-root", stateRoot], {
    detached: true,
    stdio: "ignore",
    env,
  });
  child.unref();
}

// Once per daemon start, never per request.
function logDaemonStart(level, result) {
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level, event: "daemon_start", result })}\n`,
  );
}

/**
 * ensureDaemon's start: the launchd job (macOS) or the systemd unit (Linux) where one applies, else
 * (or on its failure) a detached spawn. The two never both apply: each is gated on its platform.
 */
export function startDaemon(
  stateRoot,
  {
    nodePath,
    daemonBin,
    env,
    budgetMs,
    launchd = { applies: launchdApplies, start: startDaemonWithLaunchd },
    systemd = { applies: systemdApplies, start: startDaemonWithSystemd },
  },
) {
  const [supervisor, hook] = launchd.applies(stateRoot)
    ? ["launchd", launchd]
    : systemd.applies(stateRoot, { daemonBin })
      ? ["systemd", systemd]
      : [null, null];
  if (!hook) {
    spawnDaemon(stateRoot, { nodePath, daemonBin, env });
    return;
  }
  // env is daemonStartEnv's: its PATH is session_env daemonPath(), the one daemon PATH (ac-z7drh).
  const launched = hook.start({
    stateRoot,
    nodePath,
    daemonBin,
    env,
    budgetMs,
  });
  logDaemonStart(launched.started ? "info" : "warn", {
    path: launched.started ? supervisor : "spawn_fallback",
    ...(launched.started ? {} : { supervisor }),
    ...launched,
  });
  if (!launched.started) spawnDaemon(stateRoot, { nodePath, daemonBin, env });
}

const jobPid = (printed) =>
  Number(/^\s*pid = (\d+)$/m.exec(printed.text)?.[1]) || null;

// Boot the job out. A bootout that times out or fails is judged by the job's state read again,
// not by its exit: under load launchctl can overrun its bound after launchd already removed the
// job. Returns extra fields for a removal, or a failed() result.
function bootoutJob(call, target) {
  const bootout = call(["bootout", target]);
  if (bootout.ok) return {};
  return call(["print", target]).status === NOT_LOADED
    ? { confirmedBy: "reread", bootout: bootout.error ?? bootout.status }
    : failed("bootout", bootout);
}

/**
 * Install switch and uninstall: boot out the job (stopping its daemon) if it is loaded. `keepPid`
 * (the switch, once the new daemon serves): keep a job whose running process is that daemon.
 * `timeoutMs` bounds each launchctl call (the switch passes its stop budget, ac-498gc).
 */
export function removeDaemonLaunchdJob({
  uid = process.getuid(),
  run = spawnSync,
  keepPid = null,
  timeoutMs = LAUNCHCTL_TIMEOUT_MS,
} = {}) {
  const target = `gui/${uid}/${DAEMON_LAUNCHD_LABEL}`;
  const call = (args) => launchctl(args, run, { perCallMs: timeoutMs });
  const printed = call(["print", target]);
  const keep =
    printed.status === NOT_LOADED ||
    (keepPid !== null && isRunning(printed) && jobPid(printed) === keepPid);
  if (keep)
    return { removed: false, reason: printed.ok ? "serving" : "not_loaded" };
  const outcome = printed.ok
    ? bootoutJob(call, target)
    : failed("print", printed);
  // On removal, the daemon launchd just sent SIGTERM, if one ran: callers must not signal it again.
  return outcome.started === false
    ? { removed: false, ...outcome }
    : { removed: true, pid: jobPid(printed), ...outcome };
}
