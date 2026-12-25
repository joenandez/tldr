// Who a daemon.lock names: is its pid still the daemon that wrote it, or a reused pid (reboot, crash)?
// Reads exactly one pid, only when a caller decides whether a lock is stale: Linux /proc/<pid>/{cmdline,stat},
// macOS `ps -p <pid> -o command=`. Never a process-table scan (`ps -A`, `ps ax`): a sync full `ps` on the
// event loop is an open P0 issue. Readers are injectable so each platform path runs on any host.
// Imports nothing from src/daemon/ or src/cli/: socket_connect.mjs, state_root.mjs and bootstrap.mjs share it.
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

const text = (file) => {
  try {
    return fs.readFileSync(file, "utf8");
  } catch {
    return null;
  }
};

/** Process start time (clock ticks since boot, /proc/<pid>/stat field 22): immune to wall-clock steps. */
export function parseStatStart(stat) {
  // comm (field 2) may hold spaces and parens: split after the last ")". Field 3 is rest[0], so field 22 is rest[19].
  const rest = stat
    ?.slice(stat.lastIndexOf(")") + 1)
    .trim()
    .split(/\s+/);
  return rest?.[19] ?? null;
}

// null means "could not read": callers fail closed (treat the pid as the daemon), as before this check existed.
export function psCommand(pid) {
  try {
    return execFileSync("ps", ["-p", String(pid), "-o", "command="], {
      encoding: "utf8",
      timeout: 2_000,
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch (error) {
    return error.status === 1 ? "" : null; // exit 1, no output: no such pid
  }
}

export const defaultReaders = {
  platform: process.platform,
  alive(pid) {
    try {
      process.kill(pid, 0);
      return true;
    } catch (err) {
      return err.code === "EPERM"; // another user's process: alive, fail closed
    }
  },
  bootId: () => text("/proc/sys/kernel/random/boot_id")?.trim() || null,
  pidStart: (pid) => parseStatStart(text(`/proc/${pid}/stat`)),
  command(pid) {
    if (process.platform === "linux") {
      const raw = text(`/proc/${pid}/cmdline`);
      return raw === null ? null : raw.replaceAll("\0", " ").trim();
    }
    return process.platform === "darwin" ? psCommand(pid) : null;
  },
};

/** Fields a daemon records in its lock so a later reader can tell this process from a reused pid. Linux only. */
export function lockIdentity(readers = defaultReaders, pid = process.pid) {
  if (readers.platform !== "linux") return {};
  const boot_id = readers.bootId();
  const pid_start = readers.pidStart(pid);
  return { ...(boot_id && { boot_id }), ...(pid_start && { pid_start }) };
}

// A path's comparable forms: resolved (trailing slash, `..`, `.`) and, when it exists, symlinks followed.
function rootForms(value) {
  const forms = new Set([path.resolve(value)]);
  try {
    forms.add(fs.realpathSync(value));
  } catch {
    // absent: the resolved form is all there is
  }
  return forms;
}

/**
 * True when `command` is a tightbeam-daemon that may serve `stateRoot`. Unknown is yes (fail closed): no
 * --state-root flag (the root is env/default), or a relative value (its cwd is not ours to resolve against).
 */
export function isTightbeamDaemonCommand(command, stateRoot) {
  if (!/(^|[\s/])tightbeam-daemon(\s|$)/.test(command)) return false;
  const roots = rootForms(stateRoot);
  const flags = [...command.matchAll(/--state-root(?:=|\s+)(\S.*)/g)];
  if (flags.length === 0) return true;
  return flags.some(([, rest]) => {
    const words = rest.split(/\s+/);
    if (!path.isAbsolute(words[0])) return true;
    // The command line is space-joined, so the value may hold spaces: try each prefix.
    return words.some((_, i) =>
      [...rootForms(words.slice(0, i + 1).join(" "))].some((form) =>
        roots.has(form),
      ),
    );
  });
}

// Negative verdicts only, per readers object: a reused pid stays "not the daemon", but a positive verdict
// cannot be trusted later (the daemon dies, its pid is reused, the lock text is unchanged).
const notDaemon = new WeakMap();

/** The daemon.lock content, or null when absent or unparseable. */
export function readDaemonLock(stateRoot) {
  try {
    return JSON.parse(
      fs.readFileSync(path.join(stateRoot, "daemon.lock"), "utf8"),
    );
  } catch {
    return null;
  }
}

/**
 * True when the pid in `lock` is still the daemon that wrote it for `stateRoot`.
 * Linux: boot_id and /proc start time prove it when the lock records them (a start time needs no cmdline);
 * an older lock falls to the command line. macOS: the one-pid `ps` command line.
 * Unreadable identity fails closed (live), as the bare kill(pid, 0) check did.
 */
export function lockHolderLive(lock, stateRoot, readers = defaultReaders) {
  const pid = lock?.pid;
  if (!Number.isInteger(pid) || pid <= 0 || !readers.alive(pid)) return false;
  const key = `${stateRoot}|${pid}|${lock.started_at}|${lock.boot_id}|${lock.pid_start}`;
  if (!notDaemon.has(readers)) notDaemon.set(readers, new Set());
  const negatives = notDaemon.get(readers);
  if (negatives.has(key)) return false;
  const verdict = holderMatches(lock, stateRoot, readers);
  if (verdict === false) negatives.add(key);
  return verdict !== false; // null: unreadable, fail closed and ask again next time
}

const recentLive = new Map();

/**
 * lockHolderLive for connect retries only: a positive verdict is reused for `ttlMs`, so a retry burst against a
 * refusing daemon reads `ps` once, not once per pass. Never use it to decide a signal.
 */
export function lockHolderLiveRecent(
  lock,
  stateRoot,
  { ttlMs, readers = defaultReaders },
) {
  const key = `${stateRoot}|${lock?.pid}|${lock?.started_at}`;
  if (Date.now() - (recentLive.get(key) ?? -Infinity) < ttlMs) return true;
  const live = lockHolderLive(lock, stateRoot, readers);
  if (live) recentLive.set(key, Date.now());
  else recentLive.delete(key);
  return live;
}

/**
 * The pid daemon.lock names, only while its identity is positively proven a live daemon for `stateRoot`; else
 * null. Safe to signal: unlike lockHolderLive, an unreadable identity is not proof.
 */
export function liveDaemonLockPid(stateRoot, readers = defaultReaders) {
  const lock = readDaemonLock(stateRoot);
  const pid = lock?.pid;
  if (!Number.isInteger(pid) || pid <= 0 || !readers.alive(pid)) return null;
  return holderMatches(lock, stateRoot, readers) === true ? pid : null;
}

function holderMatches(lock, stateRoot, readers) {
  const { pid } = lock;
  if (readers.platform === "linux") {
    const boot = readers.bootId();
    if (lock.boot_id && boot && lock.boot_id !== boot) return false;
    const start = lock.pid_start ? readers.pidStart(pid) : null;
    if (start) return start === String(lock.pid_start);
  }
  const command = readers.command(pid);
  return command === null ? null : isTightbeamDaemonCommand(command, stateRoot);
}
