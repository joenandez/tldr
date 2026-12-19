// On Linux the daemon for the account's real state root runs as a systemd user unit
// (tldr-tightbeam.service, written by Helm's `service install|update`), so it lives in its own
// cgroup instead of whichever session or Helm run found it down (acad-35). Like launchd, this is a
// hook point in startDaemon: it applies only on Linux, for the account's default root, and only
// while the installed unit still runs this caller's node and daemon script. Anything else, and any
// failure here, leaves the caller to its own detached spawn.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";

import { defaultStateRoot } from "../protocol/state_root_location.mjs";

export const TIGHTBEAM_UNIT = "tldr-tightbeam.service";
export const RELAY_CONNECTOR_UNIT = "tldr-relay-connector.service";
// A client's start budget bounds the call; this caps a single call.
const SYSTEMCTL_TIMEOUT_MS = 3_000;

export function accountHome() {
  try {
    return os.userInfo().homedir;
  } catch {
    return null;
  }
}

export const userUnitPath = (unit, home = accountHome()) =>
  path.join(home, ".config", "systemd", "user", unit);

/**
 * Why `service install|update` does not write the units, or null: one rule for the writer and the
 * status check, so status never demands a unit that was deliberately not written. Nothing is
 * written under a dev Helm (it would point the production unit at a worktree), without the daemon
 * script (Helm installed standalone), or for a root other than the account's default
 * (systemdApplies serves only that). The connector also skips a root with whitespace, because
 * ConditionPathExists takes a raw path.
 */
export function unitSkips({ env, root, home, daemonBin }) {
  const tightbeam =
    [
      ["dev_daemon", () => env.HELM_DEV_DAEMON_NAME],
      ["no_daemon_script", () => !fs.existsSync(daemonBin)],
      ["non_default_root", () => path.resolve(root) !== defaultStateRoot(home)],
    ].find(([, skip]) => skip())?.[0] ?? null;
  return {
    tightbeam,
    connector: tightbeam ?? (/\s/.test(root) ? "whitespace_root" : null),
  };
}

// One structured line per decision, never per request.
function logDefault(fields) {
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level: "warn", ...fields })}\n`,
  );
}

/** The ExecStart= words of a unit as systemd hands them over (quoted, %% and $$ unescaped), or null. */
export function execStartWords(unitText) {
  const line = /^ExecStart=(.*)$/m.exec(unitText)?.[1];
  const words = line?.match(/"(?:\\.|[^"\\])*"/g);
  return (
    words?.map((word) =>
      word
        .slice(1, -1)
        .replace(/%%/g, "%")
        .replace(/\$\$/g, "$")
        .replace(/\\(.)/g, "$1"),
    ) ?? null
  );
}

const realOr = (file) => {
  try {
    return fs.realpathSync(file);
  } catch {
    return path.resolve(file);
  }
};

function readUnit(home) {
  try {
    return fs.readFileSync(userUnitPath(TIGHTBEAM_UNIT, home), "utf8");
  } catch {
    return null;
  }
}

// Why the installed unit cannot serve this caller, or null.
function staleReason(text, stateRoot, daemonBin) {
  const [node, script, flag, root] = execStartWords(text) ?? [];
  return (
    [
      ["node_missing", () => !node || !fs.existsSync(node)],
      ["script_missing", () => !script || !fs.existsSync(script)],
      ["script_mismatch", () => realOr(script) !== realOr(daemonBin ?? script)],
      [
        "state_root_mismatch",
        () =>
          flag !== "--state-root" ||
          path.resolve(root ?? "") !== path.resolve(stateRoot),
      ],
    ].find(([, stale]) => stale())?.[0] ?? null
  );
}

const warnedStale = new Set();

/**
 * True when the unit should start the daemon: Linux, the account's default root, and an installed
 * unit whose ExecStart is `<node> <this caller's daemon script> --state-root <root>` with both files
 * present. A unit that fails the last test is stale (an nvm switch, a moved or removed package):
 * `systemctl start` would return 0 and no daemon would come up, so log unit_stale and spawn.
 */
export function systemdApplies(
  stateRoot,
  {
    platform = process.platform,
    home = accountHome(),
    daemonBin,
    log = logDefault,
  } = {},
) {
  if (
    platform !== "linux" ||
    !home ||
    path.resolve(stateRoot) !== defaultStateRoot(home)
  )
    return false;
  const text = readUnit(home);
  if (text === null) return false;
  const reason = staleReason(text, stateRoot, daemonBin);
  // ensureDaemon runs on every hook and every minute: say it once per process and reason.
  const key = `${home}|${reason}`;
  if (reason && !warnedStale.has(key)) {
    warnedStale.add(key);
    log({ event: "unit_stale", unit: TIGHTBEAM_UNIT, reason });
  }
  return reason === null;
}

/** `systemctl --user start`: returns { started: true, how } or { started: false, reason, ... } for the spawn fallback. */
export function startDaemonWithSystemd({
  budgetMs = Infinity,
  run = spawnSync,
} = {}) {
  // spawnSync takes whole milliseconds only.
  const timeout = Math.floor(Math.min(SYSTEMCTL_TIMEOUT_MS, budgetMs));
  if (!(timeout > 0)) return { started: false, reason: "budget_spent" };
  const result = run("systemctl", ["--user", "start", TIGHTBEAM_UNIT], {
    encoding: "utf8",
    timeout,
  });
  // The unit's ExecStartPost holds `systemctl start` until the socket answers (up to 30 s). Our
  // timeout killed the client, not systemd's start job: the unit is still coming up, and a spawn
  // now would race it. ensureDaemon's poll decides; a failed start is an error, not a timeout.
  const how =
    result.status === 0
      ? "systemctl_start"
      : result.error?.code === "ETIMEDOUT" && "systemctl_start_pending";
  if (how) return { started: true, how };
  return {
    started: false,
    reason: "start_failed",
    status: result.status ?? null,
    error: result.error?.code ?? null,
    output: `${result.stdout ?? ""}${result.stderr ?? ""}`.trim().slice(0, 300),
  };
}
