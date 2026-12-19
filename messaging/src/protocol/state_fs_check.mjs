// Start-up proof of which filesystem holds HOME and the state dir (acad-104). A lazily restored Boat
// home shows up as fstype "fuse*" (source "ascii-lazyfs"), the host where a stale SQLite -shm can come
// back. Each long-lived process (tightbeam daemon, relay connector, relay serve) calls
// `logStateFsCheck({ log, stateDir })` once at start: one `state_fs_check` line, level warn if either
// fstype starts with "fuse", else info. `log(level, fields)` is the same callback shape as
// sqlite_idle_checkpoint.mjs. Linux only: the fstype is the longest mount-point prefix of the realpath
// in /proc/self/mountinfo. Elsewhere the line is still logged, with fstype null.
import { readFileSync, realpathSync } from "node:fs";
import { homedir } from "node:os";

const octal = (text) =>
  text.replace(/\\([0-7]{3})/g, (_, o) => String.fromCharCode(parseInt(o, 8)));

// mountinfo line: "<id> <parent> <maj:min> <root> <mount point> <opts> [optional...] - <fstype> <source> <super opts>"
export function parseMountinfo(text) {
  const mounts = [];
  for (const line of text.split("\n")) {
    const [left, right] = line.split(" - ");
    const fstype = right?.split(" ")[0];
    const mountPoint = left.split(" ")[4];
    if (fstype && mountPoint)
      mounts.push({ mountPoint: octal(mountPoint), fstype });
  }
  return mounts;
}

const covers = (mountPoint, path) =>
  mountPoint === "/" ||
  path === mountPoint ||
  path.startsWith(`${mountPoint}/`);

// fstype of the longest mount point that contains `path` (absolute, real), or null.
export function fsTypeOf(mountinfoText, path) {
  let best = null;
  for (const mount of parseMountinfo(mountinfoText)) {
    if (
      covers(mount.mountPoint, path) &&
      (!best || mount.mountPoint.length >= best.mountPoint.length)
    )
      best = mount;
  }
  return best?.fstype ?? null;
}

const readMountinfo = () =>
  process.platform === "linux"
    ? readFileSync("/proc/self/mountinfo", "utf8")
    : null;

export function logStateFsCheck({
  log,
  stateDir,
  home = homedir(),
  mountinfo = readMountinfo,
}) {
  try {
    const text = mountinfo();
    const realHome = realpathSync(home);
    const realState = realpathSync(stateDir);
    const homeFs = text === null ? null : fsTypeOf(text, realHome);
    const stateFs = text === null ? null : fsTypeOf(text, realState);
    const fuse = [homeFs, stateFs].some((t) => t?.startsWith("fuse"));
    log(fuse ? "warn" : "info", {
      event: "state_fs_check",
      params: {
        home,
        home_fstype: homeFs,
        state_dir: realState,
        state_fstype: stateFs,
      },
      status: fuse ? "warn" : "ok",
    });
  } catch (err) {
    log("warn", {
      event: "state_fs_check_failed",
      params: { home, state_dir: stateDir },
      result: { error: err.message },
      status: "warn",
      stack: err.stack,
    });
  }
}
