// One local install (local:update or local:rollback) at a time per user. An install replaces the
// one installed source tree and the one set of launchd jobs, so two at once break each other, and
// one's rollback undoes the other. The sentinel and other CLI processes read the same lock: they
// must not repair or rewrite a service while an install is moving it.
import {
  closeSync,
  constants,
  futimesSync,
  ftruncateSync,
  mkdirSync,
  openSync,
  readFileSync,
  statSync,
  writeSync,
} from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

// darwin open(2) flags Node does not name. The kernel drops the lock when the
// holder exits, even on SIGKILL, so there is no stale lock to judge. Node opens
// with O_CLOEXEC, so a child holds the lock only when it is given the fd.
// shortcut: other platforms ignore the bits, so there is no lock; local:update
// refuses non-darwin (scripts/local-update.mjs). Upgrade if that changes.
const O_SHLOCK = 0x10;
const O_EXLOCK = 0x20;
// The installer's children (such as `service update`) carry the holder's pid here.
const OWNER_ENV = "TLDR_LOCAL_INSTALL_PID";
// Counted from the last touch(). A native install can wait for a person before it moves a service;
// supervision must not stay off that long.
const STAND_DOWN_MAX_MS = 30 * 60_000;

const isHeld = (error) =>
  error.code === "EAGAIN" || error.code === "EWOULDBLOCK";

const lockFile = (home) =>
  join(home, "Library", "Application Support", "tldr", "local-install.lock");

// Never unlink a lock file: a waiter may already hold an open descriptor on it.
export function openExclusive(file, { waitMs, onBusy }) {
  mkdirSync(dirname(file), { recursive: true });
  const flags =
    constants.O_RDWR | constants.O_CREAT | constants.O_NONBLOCK | O_EXLOCK;
  const deadline = Date.now() + waitMs;
  for (;;) {
    try {
      return openSync(file, flags, 0o600);
    } catch (error) {
      if (!isHeld(error)) throw error;
    }
    if (Date.now() >= deadline) throw onBusy();
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 250);
  }
}

const readPid = (file) => {
  try {
    return Number(readFileSync(file, "utf8")) || null;
  } catch {
    return null;
  }
};

function busyError(pid, message) {
  return Object.assign(
    new Error(
      `another tldr local install is running (pid ${pid ?? "unknown"}); ${message}`,
    ),
    { code: "install_in_progress", exitCode: 1, details: { holder_pid: pid } },
  );
}

// The short wait covers a reader that is testing the lock at this moment.
export function holdLocalInstallLock({
  home = homedir(),
  waitMs = 2_000,
} = {}) {
  if (process.platform !== "darwin")
    return Object.assign(() => {}, { touch() {} });
  const file = lockFile(home);
  const fd = openExclusive(file, {
    waitMs,
    onBusy: () =>
      busyError(
        readPid(file),
        "nothing was changed. Run this again after it ends.",
      ),
  });
  ftruncateSync(fd, 0);
  writeSync(fd, String(process.pid), 0);
  process.env[OWNER_ENV] = String(process.pid);
  const release = () => {
    delete process.env[OWNER_ENV];
    closeSync(fd);
  };
  // Call before the services start to move: the sentinel's stand-down starts again here.
  const touch = () => futimesSync(fd, new Date(), new Date());
  return Object.assign(release, { touch });
}

function isLocked(file) {
  try {
    closeSync(
      openSync(file, constants.O_RDONLY | constants.O_NONBLOCK | O_SHLOCK),
    );
    return false;
  } catch (error) {
    return isHeld(error);
  }
}

// The running install, or null. An install that this process belongs to is not reported.
export function otherLocalInstall({ home = homedir() } = {}) {
  const file = lockFile(home);
  if (!isLocked(file)) return null;
  const pid = readPid(file);
  if (pid !== null && String(pid) === process.env[OWNER_ENV]) return null;
  return { pid, heldMs: Date.now() - statSync(file).mtimeMs };
}

export function sentinelMustStandDown(options) {
  const install = otherLocalInstall(options);
  return install && install.heldMs < STAND_DOWN_MAX_MS ? install : null;
}

export function assertNoOtherLocalInstall(what, options) {
  const install = otherLocalInstall(options);
  if (install) throw busyError(install.pid, `${what} was not changed.`);
}
