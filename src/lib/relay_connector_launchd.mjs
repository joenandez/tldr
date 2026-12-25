// macOS launchd job for the relay connector. OFF by default: nothing in tldr calls this module;
// only `node src/lib/relay_connector_launchd.mjs install` (or enable()) creates and loads the job.
//
// Why a LaunchAgent in ~/Library/LaunchAgents and not the state-root plist the daemon uses: the daemon's
// job is bootstrapped for one boot and re-created by whichever client finds it down. The connector has no
// such client, so its plist must live where launchd loads it at every login (RunAtLoad). Helm's scheduler
// does the same (scheduling/src/lib/service.mjs).
//
// A LaunchAgent starts at login, not at boot: on this Mac that is accepted (a logged-in desktop is where the
// agents run). It does not start the tightbeam daemon; the connector waits for it.
//
// Exit 78 means a human must act (relay_app_changed, key_rotated, a persistent duplicate_host): systemd says
// RestartPreventExitStatus=78. launchd has no per-code rule: KeepAlive {SuccessfulExit:false} restarts on any
// non-zero exit. So the job runs a small sh wrapper that turns 78 into 0 (not restarted), forwards SIGTERM
// to node, and exits 0 at once when the host is not enrolled (the unit is inert, like the Linux
// ConditionPathExists=host.json). Every other failure exits non-zero and is restarted after ThrottleInterval.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

import { relayDir } from "../../messaging/src/protocol/relay_host.mjs";
import { resolveServiceNodeExecutable } from "./node_exec.mjs";
import { EX_CONFIG } from "./relay_connector_session.mjs";

export const CONNECTOR_LAUNCHD_LABEL = "ai.tldr-agent.relay-connector";
const LAUNCHCTL = "/bin/launchctl";
const SELF = fileURLToPath(import.meta.url);

// $0 name, $1 node, $2 connector script, $3 host.json
export const WRAPPER = [
  '[ -f "$3" ] || exit 0',
  '"$1" "$2" & p=$!',
  "trap 'kill -TERM $p 2>/dev/null' TERM INT",
  "wait $p; rc=$?; trap - TERM INT",
  // a trapped signal interrupts the first wait while node still runs: wait again for its real status
  "if kill -0 $p 2>/dev/null; then wait $p; rc=$?; fi",
  `[ "$rc" -eq ${EX_CONFIG} ] && exit 0`,
  'exit "$rc"',
].join("; ");

const xml = (v) =>
  String(v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

export function connectorPlist({
  nodePath,
  connectorScript,
  stateRoot,
  env = {},
  label = CONNECTOR_LAUNCHD_LABEL,
}) {
  const args = [
    "/bin/sh",
    "-c",
    WRAPPER,
    "tldr-relay-connector",
    nodePath,
    connectorScript,
    path.join(relayDir(stateRoot), "host.json"),
  ]
    .map((a) => `<string>${xml(a)}</string>`)
    .join("");
  const vars = Object.entries({ ...env, TIGHTBEAM_STATE_ROOT: stateRoot })
    .filter(([, v]) => v !== undefined)
    .map(([k, v]) => `<key>${xml(k)}</key><string>${xml(v)}</string>`)
    .join("");
  const log = xml(path.join(relayDir(stateRoot), "connector.log"));
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>${xml(label)}</string>
<key>ProgramArguments</key><array>${args}</array>
<key>EnvironmentVariables</key><dict>${vars}</dict>
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
<key>ThrottleInterval</key><integer>5</integer>
<key>ExitTimeOut</key><integer>10</integer>
<key>ProcessType</key><string>Interactive</string>
<key>StandardErrorPath</key><string>${log}</string>
<key>StandardOutPath</key><string>${log}</string>
</dict></plist>
`;
}

export const plistPath = (
  home = os.homedir(),
  label = CONNECTOR_LAUNCHD_LABEL,
) => path.join(home, "Library", "LaunchAgents", `${label}.plist`);

const defaults = () => ({
  home: os.homedir(),
  uid: process.getuid(),
  run: spawnSync,
  platform: process.platform,
  resolveNode: resolveServiceNodeExecutable, // the repo's resolver, as the Helm service and the Linux unit use
  sleep: (ms) =>
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms),
  connectorScript: path.join(path.dirname(SELF), "relay_connector.mjs"),
  log: (entry) =>
    process.stderr.write(
      `${JSON.stringify({ ts: new Date().toISOString(), ...entry })}\n`,
    ),
});

function launchctl(run, args) {
  const r = run(LAUNCHCTL, args, { encoding: "utf8", timeout: 10_000 });
  return {
    ok: r.status === 0,
    status: r.status,
    output: `${r.stdout ?? ""}${r.stderr ?? ""}`.trim().slice(0, 300),
  };
}

// launchctl bootstrap right after bootout can fail with EIO (5) while launchd finishes removing the old job.
const BOOTSTRAP_ATTEMPTS = 4;
const BOOTSTRAP_RETRY_MS = 500;
function bootstrap(o, file) {
  let result = launchctl(o.run, ["bootstrap", `gui/${o.uid}`, file]);
  for (let i = 1; i < BOOTSTRAP_ATTEMPTS && !result.ok; i += 1) {
    o.sleep(BOOTSTRAP_RETRY_MS * i);
    result = launchctl(o.run, ["bootstrap", `gui/${o.uid}`, file]);
  }
  return result;
}

function refuse(o, reason, extra = {}) {
  o.log({
    event: "relay_connector_launchd",
    status: "refused",
    result: { action: "enable", reason, ...extra },
  });
  return { ok: false, reason, ...extra };
}

// Atomic, owner-only; launchd refuses a group- or world-writable plist.
function writePlist(file, xmlText) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(tmp, xmlText, { mode: 0o600 });
  fs.renameSync(tmp, file);
}

// The explicit switch. Never throws on a refusal: { ok:false, reason }.
export function enable(stateRoot, options = {}) {
  const o = { ...defaults(), ...options };
  const enrolled = fs.existsSync(path.join(relayDir(stateRoot), "host.json"));
  const why = [
    [o.platform !== "darwin", "not_macos"],
    [!enrolled, "not_enrolled"],
  ].find(([bad]) => bad);
  if (why) return refuse(o, why[1]);
  const file = plistPath(o.home);
  writePlist(
    file,
    connectorPlist({
      nodePath: o.nodePath ?? o.resolveNode(),
      connectorScript: o.connectorScript,
      stateRoot,
    }),
  );
  const target = `gui/${o.uid}/${CONNECTOR_LAUNCHD_LABEL}`;
  launchctl(o.run, ["enable", target]); // clears an earlier `disable`
  launchctl(o.run, ["bootout", target]); // replace a loaded definition; fails when absent
  const boot = bootstrap(o, file);
  if (!boot.ok)
    return refuse(o, "bootstrap_failed", {
      status: boot.status,
      output: boot.output,
    });
  o.log({
    event: "relay_connector_launchd",
    status: "ok",
    result: { action: "enable", plist: file },
  });
  return { ok: true, plist: file };
}

export function disable(options = {}) {
  const o = { ...defaults(), ...options };
  launchctl(o.run, ["bootout", `gui/${o.uid}/${CONNECTOR_LAUNCHD_LABEL}`]);
  fs.rmSync(plistPath(o.home), { force: true });
  o.log({
    event: "relay_connector_launchd",
    status: "ok",
    result: { action: "disable" },
  });
  return { ok: true };
}

export function status(options = {}) {
  const o = { ...defaults(), ...options };
  const printed = launchctl(o.run, [
    "print",
    `gui/${o.uid}/${CONNECTOR_LAUNCHD_LABEL}`,
  ]);
  return { installed: fs.existsSync(plistPath(o.home)), loaded: printed.ok };
}

// node src/lib/relay_connector_launchd.mjs install|uninstall|status [state root]
if (process.argv[1] && path.resolve(process.argv[1]) === SELF) {
  const [verb, root] = process.argv.slice(2);
  const stateRoot = path.resolve(
    root ?? process.env.TIGHTBEAM_STATE_ROOT ?? "",
  );
  const actions = {
    install: () => enable(stateRoot),
    uninstall: () => disable(),
    status: () => status(),
  };
  if (
    !actions[verb] ||
    (verb === "install" && !root && !process.env.TIGHTBEAM_STATE_ROOT)
  ) {
    process.stderr.write(
      "usage: relay_connector_launchd.mjs install <state root> | uninstall | status\n",
    );
    process.exitCode = 2;
  } else {
    const r = actions[verb]();
    process.stdout.write(`${JSON.stringify(r)}\n`);
    process.exitCode = r.ok === false ? 1 : 0;
  }
}
