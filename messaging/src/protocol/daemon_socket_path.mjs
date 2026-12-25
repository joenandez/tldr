// Where the daemon's socket lives. Every client still names the legacy socket,
// <state root>/tightbeam.sock; on Linux the daemon also binds a runtime socket on tmpfs,
// /run/user/<uid>/tldr/<hash>.sock, and connectDaemonSocket prefers it. Why: on a lazily restored
// host (Boat cold resume) the state root sits on a FUSE mount that later retires, and a socket bound
// there refuses every connection after the swap; /run is never lazy. The path comes from the uid,
// not $XDG_RUNTIME_DIR, because units, hooks, Helm jobs and ssh shells do not agree on that variable.
// The hash of the state root's real path keeps separate roots (tests, a fresh HOME) apart and the
// path under the 108-byte socket limit.
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";

export const LEGACY_SOCKET_NAME = "tightbeam.sock";

export const legacySocketPath = (stateRoot) =>
  path.join(stateRoot, LEGACY_SOCKET_NAME);

function realRoot(stateRoot) {
  try {
    return fs.realpathSync(stateRoot);
  } catch {
    return path.resolve(stateRoot);
  }
}

const statOrNull = (stat, p) => {
  try {
    return stat(p) ?? null;
  } catch {
    return null;
  }
};

/** /run/user/<uid>/tldr/<hash>.sock for this state root, or null when there is no runtime dir we own. */
export function runtimeSocketPath(
  stateRoot,
  {
    platform = process.platform,
    uid = process.getuid?.(),
    stat = (p) => fs.statSync(p, { throwIfNoEntry: false }),
    realpath = realRoot,
  } = {},
) {
  const dir = `/run/user/${uid}`;
  const st =
    platform === "linux" && uid !== undefined ? statOrNull(stat, dir) : null;
  const owned = Boolean(st?.isDirectory() && st.uid === uid);
  const hash = () =>
    createHash("sha256").update(realpath(stateRoot)).digest("hex").slice(0, 16);
  return owned ? path.join(dir, "tldr", `${hash()}.sock`) : null;
}

/** The runtime socket for a legacy socket path, when one is bound there now; else null. */
export function boundRuntimeSocket(legacyPath, opts) {
  const runtime =
    path.basename(legacyPath) === LEGACY_SOCKET_NAME
      ? runtimeSocketPath(path.dirname(legacyPath), opts)
      : null;
  const bound = runtime
    ? statOrNull((p) => fs.lstatSync(p, { throwIfNoEntry: false }), runtime)
    : null;
  return bound?.isSocket() ? runtime : null;
}
