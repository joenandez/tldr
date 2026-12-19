import { existsSync } from "node:fs";
import { userInfo } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import {
  RELAY_CONNECTOR_UNIT,
  TIGHTBEAM_UNIT,
  unitSkips,
} from "../../messaging/src/cli/daemon_systemd.mjs";
import { resolveStateRoot } from "../../messaging/src/protocol/state_root_location.mjs";
import { ensureLinger, lingerEnabled } from "./wsl_setup.mjs";

// The Tightbeam and relay connector systemd units, and linger, in `tldr-agents setup|status` on
// Linux (acad-35). Everything goes through the injected `run`.

// stderr: stdout carries the JSON result.
const warn = (event, fields) =>
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level: "warn", event, ...fields })}\n`,
  );

const RE_ENROLL =
  "re-enroll this host (`tightbeam relay enroll --force`); repair cannot fix it";

export async function unitActive(run, unit) {
  const result = await run("systemctl", ["--user", "is-active", unit]);
  return result.ok && result.stdout.trim() === "active";
}

// What to read when the Tightbeam unit is `failed`: the startup self-check (no socket twice) or a
// daemon that cannot stay up. Repair resets the failure and starts it again.
const TIGHTBEAM_FAILED =
  "Tightbeam is failed: its socket did not answer after a restart (tightbeam_unit_selfcheck_failed) or the daemon kept exiting. Read: journalctl --user -u tldr-tightbeam; then run: tldr-agents repair";

// A unit is up only when it runs now and starts at boot; `failed` is systemd's own verdict.
async function unitState(run, name) {
  const [active, enabled, failedRun] = await Promise.all([
    unitActive(run, name),
    run("systemctl", ["--user", "is-enabled", name]),
    run("systemctl", ["--user", "is-failed", name]),
  ]);
  const failed = failedRun.ok && failedRun.stdout.trim() === "failed";
  return {
    name,
    active,
    enabled: enabled.ok && enabled.stdout.trim() === "enabled",
    failed,
    ...(failed && name === TIGHTBEAM_UNIT && { remediation: TIGHTBEAM_FAILED }),
  };
}

const DAEMON_BIN = join(
  dirname(dirname(dirname(fileURLToPath(import.meta.url)))),
  "messaging",
  "bin",
  "tightbeam-daemon",
);

// The connector runs only on an enrolled host: enrollment writes <root>/relay/host.json.
const relayEnrolled = (env, home) =>
  existsSync(join(resolveStateRoot({ env, home }), "relay", "host.json"));

const lingerUser = (env) => env.USER ?? userInfo().username;
const lingerRemediation = (user) => `sudo loginctl enable-linger ${user}`;

async function relayStatus(run, unit) {
  const shown = await run("systemctl", [
    "--user",
    "show",
    "-p",
    "ExecMainStatus",
    RELAY_CONNECTOR_UNIT,
  ]);
  const code = /^ExecMainStatus=(\d+)/m.exec(shown.stdout ?? "")?.[1];
  const exitStatus = code === undefined ? null : Number(code);
  return {
    enrolled: true,
    active: unit.active,
    enabled: unit.enabled,
    exit_status: exitStatus,
    ...(exitStatus === 78 && { remediation: RE_ENROLL }),
  };
}

/**
 * Health of the tldr units and linger. `up` is the units' share of "platform up": Tightbeam
 * always, the connector once enrolled, linger only once enrolled (a warning before that, and on WSL
 * wsl_setup checks its own).
 */
export async function unitsStatus({ run, env, home, wsl }) {
  const enrolled = relayEnrolled(env, home);
  const user = lingerUser(env);
  // A unit that `service install|update` deliberately did not write is not required (F3).
  const skipped = unitSkips({
    env,
    home,
    root: resolveStateRoot({ env, home }),
    daemonBin: DAEMON_BIN,
  });
  const [tightbeam, connector, linger] = await Promise.all([
    skipped.tightbeam ? null : unitState(run, TIGHTBEAM_UNIT),
    enrolled && !skipped.connector
      ? unitState(run, RELAY_CONNECTOR_UNIT)
      : null,
    wsl ? null : lingerEnabled({ run, user }),
  ]);
  const units = [tightbeam, connector].filter(Boolean);
  const lingerRequired = !wsl && enrolled;
  return {
    units,
    skipped,
    relay: connector ? await relayStatus(run, connector) : { enrolled },
    linger: wsl ? null : { enabled: linger, required: lingerRequired },
    warnings:
      wsl || linger
        ? []
        : [
            `linger is off: Tightbeam and Helm stop when you log out and do not restart after a reboot until someone logs in. Run: ${lingerRemediation(user)}`,
          ],
    up:
      units.every((unit) => unit.active && unit.enabled) &&
      (!lingerRequired || linger),
  };
}

// Without linger the user manager, and so every unit, stops at logout. WSL has its own step. A
// failure is a warning until the host is enrolled; then the connector needs it.
export async function lingerStep({ wsl, step, env, home, run }) {
  if (wsl) return;
  await step("linger", async () => {
    const user = lingerUser(env);
    try {
      await ensureLinger({ run, user });
    } catch (error) {
      if (!relayEnrolled(env, home)) {
        warn("linux_linger_unavailable", { user, code: error.code });
        return;
      }
      throw Object.assign(error, {
        code: "linger_failed",
        remediation: lingerRemediation(user),
      });
    }
  });
}
