import {
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { spawnSync } from "node:child_process";

import {
  RELAY_CONNECTOR_UNIT,
  TIGHTBEAM_UNIT,
  unitSkips,
  userUnitPath,
} from "../../../messaging/src/cli/daemon_systemd.mjs";
import { SELFCHECK_FINAL_SIGNAL } from "../../../messaging/src/cli/unit_selfcheck.mjs";
import { DAEMON_OPEN_FILES } from "../../../messaging/src/cli/daemon_launchd.mjs";
import { DAEMON_EXIT_TIMEOUT_S } from "../../../messaging/src/protocol/daemon_stop_policy.mjs";
import { resolveServiceNodeExecutable, runtimePath } from "./node_exec.mjs";
import { tightbeamStateRoot } from "./tightbeam_sessions.mjs";

// The tldr-tightbeam and tldr-relay-connector systemd user units that `service install|update`
// writes beside helm-tasks.service on Linux (acad-35). Every step here is best-effort: Helm's own
// unit is installed and started first, and nothing here throws into that path.

export { RELAY_CONNECTOR_UNIT, TIGHTBEAM_UNIT };
const UNITS = [TIGHTBEAM_UNIT, RELAY_CONNECTOR_UNIT];
// RestartSteps= and RestartMaxDelaySec= arrived in systemd 254.
const BACKOFF_MIN_SYSTEMD = 254;
// A crash-storm guard only. It must not decide the self-check's verdict: NRestarts and the start
// limit also count ordinary crashes and `systemctl start`s, so a low burst turned two crashes into
// `failed`. The self-check ends the unit itself (SELFCHECK_FINAL_SIGNAL).
const START_LIMIT_BURST = 10;
const START_LIMIT_INTERVAL_S = 300;
// The agreed place for credentials a woken session needs (the unit's env is not a login shell's).
const ENV_FILE = "EnvironmentFile=-%h/.config/tldr-agents/daemon.env";

// One systemd word, double-quoted so spaces survive (WSL /mnt/c/Program Files).
// Unit values expand %specifiers; ExecStart also expands $VARS.
export function systemdQuote(value, { exec = false } = {}) {
  const word = String(value).replace(/[\\"]/g, "\\$&").replace(/%/g, "%%");
  return `"${exec ? word.replace(/\$/g, "$$$$") : word}"`;
}

const execStart = (args, key = "ExecStart") =>
  `${key}=${args.map((arg) => systemdQuote(arg, { exec: true })).join(" ")}`;

const environment = (env) =>
  Object.entries(env)
    .map(([k, v]) => `Environment=${systemdQuote(`${k}=${v}`)}`)
    .join("\n");

export function tightbeamUnitContent({
  nodePath,
  daemonBin,
  selfcheckScript,
  root,
  version,
  nodePathEnv,
  restartBackoff,
}) {
  // KillMode=process: woken agent sessions are detached children that must outlive a daemon
  // restart (as AbandonProcessGroup does on macOS). Restart=always: a SIGTERM'd daemon exits 0 and
  // must still come back. ExecStartPost= is the startup self-check: no socket 30 s after a start
  // fails the start and systemd restarts the unit; the next failed check signals the main process
  // with SELFCHECK_FINAL_SIGNAL, and RestartPreventExitStatus= (tested against the main process's
  // exit status, not the control process's) leaves the unit `failed`. --supervised: only this unit
  // may replace a verified lock holder (INVOCATION_ID is inherited by the unit's children).
  return `# tldr ${version}
[Unit]
Description=tldr Tightbeam messaging daemon
StartLimitIntervalSec=${START_LIMIT_INTERVAL_S}
StartLimitBurst=${START_LIMIT_BURST}

[Service]
${execStart([nodePath, daemonBin, "--state-root", root, "--supervised"])}
${execStart([nodePath, selfcheckScript, "--state-root", root], "ExecStartPost")}
${environment({ PATH: nodePathEnv, TIGHTBEAM_STATE_ROOT: root })}
${ENV_FILE}
Restart=always
RestartSec=2
RestartPreventExitStatus=${SELFCHECK_FINAL_SIGNAL}
${restartBackoff ? "RestartSteps=5\nRestartMaxDelaySec=60\n" : ""}KillMode=process
TimeoutStopSec=${DAEMON_EXIT_TIMEOUT_S}
LimitNOFILE=${DAEMON_OPEN_FILES}

[Install]
WantedBy=default.target
`;
}

export function relayConnectorUnitContent({
  nodePath,
  connectorScript,
  root,
  version,
  nodePathEnv,
}) {
  // Inert until the host is enrolled. Exit 78 (relay_app_changed, or duplicate_host persisting)
  // means a human must act, so it is never restarted. Wants=, not Requires=: the connector retries
  // the daemon handshake itself.
  return `# tldr ${version}
[Unit]
Description=tldr relay connector
Wants=${TIGHTBEAM_UNIT}
After=${TIGHTBEAM_UNIT}
ConditionPathExists=${join(root, "relay", "host.json").replace(/%/g, "%%")}
ConditionPathExists=${connectorScript.replace(/%/g, "%%")}
StartLimitIntervalSec=0

[Service]
${execStart([nodePath, connectorScript])}
${environment({ PATH: nodePathEnv, TIGHTBEAM_STATE_ROOT: root })}
${ENV_FILE}
Restart=always
RestartSec=5
RestartPreventExitStatus=78

[Install]
WantedBy=default.target
`;
}

/** The major version from `systemctl --version`, or null. */
export function systemdMajorVersion(run = spawnSync) {
  try {
    const out = run("systemctl", ["--version"], { encoding: "utf8" });
    const major = /^systemd (\d+)/.exec(
      out.status === 0 ? (out.stdout ?? "") : "",
    )?.[1];
    return major ? Number(major) : null;
  } catch {
    return null;
  }
}

function logDefault(level, event, fields) {
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level, event, ...fields })}\n`,
  );
}

function packageVersion(pkg) {
  try {
    return JSON.parse(readFileSync(join(pkg, "package.json"), "utf8")).version;
  } catch {
    return "unknown";
  }
}

// True when the file was written because its bytes differ.
function writeIfChanged(file, content) {
  if (existsSync(file) && readFileSync(file, "utf8") === content) return false;
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, content, "utf8");
  return true;
}

// Units written (or rewritten) in this process. `service update` installs and then starts in one
// process, so this is how the start step knows which running unit needs a restart.
const changedInProcess = new Set();

function writeBoth({ pkg, daemonBin, home, root, run, nodePath, log, skips }) {
  const changed = new Set();
  const node = nodePath ?? resolveServiceNodeExecutable();
  const base = {
    nodePath: node,
    root,
    version: packageVersion(pkg),
    nodePathEnv: runtimePath([node]),
  };
  const backoff = (systemdMajorVersion(run) ?? 0) >= BACKOFF_MIN_SYSTEMD;
  const write = (unit, content) => {
    if (writeIfChanged(userUnitPath(unit, home), content)) changed.add(unit);
  };
  write(
    TIGHTBEAM_UNIT,
    tightbeamUnitContent({
      ...base,
      daemonBin,
      selfcheckScript: join(
        pkg,
        "messaging",
        "src",
        "cli",
        "unit_selfcheck.mjs",
      ),
      restartBackoff: backoff,
    }),
  );
  const connector = skips.connector ? `skipped_${skips.connector}` : "written";
  if (!skips.connector)
    write(
      RELAY_CONNECTOR_UNIT,
      relayConnectorUnitContent({
        ...base,
        connectorScript: join(pkg, "src", "lib", "relay_connector.mjs"),
      }),
    );
  else
    log("warn", "tldr_units_skipped", {
      reason: connector,
      unit: RELAY_CONNECTOR_UNIT,
    });
  log("info", "tldr_units_written", { changed: [...changed], backoff });
  return { changed, connector };
}

/**
 * Write the two units for the script's package. `schedulerScript` is the resolved
 * <pkg>/scheduling/src/helm-tasks.mjs. Returns { changed, skipped?, connector? }; never throws.
 */
export function writeTldrUnits(
  schedulerScript,
  {
    home = homedir(),
    root = tightbeamStateRoot(),
    env = process.env,
    run = spawnSync,
    nodePath,
    log = logDefault,
  } = {},
) {
  const result = { changed: new Set() };
  try {
    const pkg = resolve(dirname(schedulerScript), "..", "..");
    const daemonBin = join(pkg, "messaging", "bin", "tightbeam-daemon");
    const skips = unitSkips({ env, daemonBin, root, home });
    const skipped = skips.tightbeam;
    if (skipped === "no_daemon_script")
      for (const unit of UNITS)
        rmSync(userUnitPath(unit, home), { force: true });
    if (skipped) {
      log("info", "tldr_units_skipped", { reason: skipped });
      result.skipped = skipped;
    } else
      Object.assign(
        result,
        writeBoth({ pkg, daemonBin, home, root, run, nodePath, log, skips }),
      );
  } catch (error) {
    log("error", "tldr_units_write_failed", {
      message: error.message,
      stack: error.stack,
    });
  }
  for (const unit of result.changed) changedInProcess.add(unit);
  return result;
}

// `enable --now` returns when the unit's start does, and that waits for the 30 s self-check (a
// failing check, then one restart and a second check, also ends it): one check with room to spare.
const CTL_TIMEOUT_MS = 10_000;
const ENABLE_TIMEOUT_MS = 45_000;

// One systemctl call that never throws: { ok, status }, logged with its latency. A timeout kills
// the client, not systemd's job.
function ctl({ run, log }, args, timeout = CTL_TIMEOUT_MS) {
  const started = Date.now();
  let status = null;
  let error = null;
  try {
    const result = run("systemctl", ["--user", ...args], {
      encoding: "utf8",
      timeout,
    });
    status = result.status ?? null;
    if (status !== 0)
      error = (result.stderr || result.stdout || result.error?.code || "")
        .toString()
        .trim()
        .slice(0, 300);
  } catch (caught) {
    error = caught.message;
  }
  if (status !== 0 && args[0] !== "is-active")
    log("warn", "tldr_units_systemctl_failed", {
      args: args.join(" "),
      status,
      error,
    });
  return { ok: status === 0, status, latency_ms: Date.now() - started };
}

/**
 * Enable and start the installed tldr units, after Helm's own. A unit written or rewritten in this
 * process is restarted only if it was already running (a first start needs no restart).
 */
export function startTldrUnits({
  home = homedir(),
  env = process.env,
  run = spawnSync,
  log = logDefault,
  changed = changedInProcess,
} = {}) {
  if (env.HELM_DEV_DAEMON_NAME) return;
  const units = UNITS.filter((unit) => existsSync(userUnitPath(unit, home)));
  if (!units.length) return;
  const wasActive = new Set(
    units.filter((unit) => ctl({ run, log }, ["is-active", unit]).ok),
  );
  // A unit the self-check left `failed` (start limit hit) would refuse this start until reset.
  if (units.includes(TIGHTBEAM_UNIT))
    ctl({ run, log }, ["reset-failed", TIGHTBEAM_UNIT]);
  ctl({ run, log }, ["enable", "--now", ...units], ENABLE_TIMEOUT_MS);
  for (const unit of units)
    if (changed.has(unit) && wasActive.has(unit))
      ctl({ run, log }, ["restart", unit], ENABLE_TIMEOUT_MS);
  log("info", "tldr_units_started", { units, was_active: [...wasActive] });
  changed.clear();
}

/** Stop, disable and delete the units. Returns true when it removed any. A dev Helm removes nothing. */
export function removeTldrUnits({
  home = homedir(),
  env = process.env,
  run = spawnSync,
  log = logDefault,
} = {}) {
  if (env.HELM_DEV_DAEMON_NAME) return false;
  const units = UNITS.filter((unit) => existsSync(userUnitPath(unit, home)));
  if (!units.length) return false;
  ctl({ run, log }, ["disable", "--now", ...units]);
  for (const unit of units) rmSync(userUnitPath(unit, home), { force: true });
  ctl({ run, log }, ["daemon-reload"]);
  log("info", "tldr_units_removed", { units });
  return true;
}
