// Startup self-check for tldr-tightbeam.service. The unit runs this as ExecStartPost=, so
// it fires on every unit start, boot and cold resume included, with no ensureDaemon caller around.
// It exits 1 when no Tightbeam socket answers within SELFCHECK_TIMEOUT_MS, which fails the start.
// "Final" is decided here, not by systemd's counters (NRestarts and StartLimitBurst also count
// ordinary crashes and `systemctl start`s). A marker file in the state root (older than
// MARKER_TTL_MS counts as none, so a reboot or cold resume does not carry it) says "the previous check failed":
//   - fail, no marker: write it, exit 1. Restart=always restarts the unit once.
//   - fail, marker:    clear it, SIGUSR2 the main process, exit 1. systemd restarts on the main
//     process's exit status (service_shall_restart tests main_exec_status), and
//     RestartPreventExitStatus=SIGUSR2 matches that signal, so the unit ends `failed`. An exit 1
//     from this ExecStartPost alone would not match and the unit would restart again.
//   - success:         clear the marker.
// A probe only reads: a slow but healthy daemon is never killed, and one that answers in time lets
// the unit go active.
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { boundRuntimeSocket } from "../protocol/daemon_socket_path.mjs";

export const SELFCHECK_TIMEOUT_MS = 30_000;
// Restarts allowed after the first failed check, then the unit ends `failed`.
export const SELFCHECK_RESTARTS = 1;
// The signal that marks the final failure; the unit lists it in RestartPreventExitStatus=. Nothing
// else sends it, and node has no default handler, so the daemon dies of it.
export const SELFCHECK_FINAL_SIGNAL = "SIGUSR2";
// A marker older than this is stale (a check failed, the unit was stopped, much later it started
// again): it covers a failed check, the restart gap (at most 60 s of backoff) and the next check.
export const MARKER_TTL_MS = 180_000;
const POLL_MS = 250;
const PROBE_TIMEOUT_MS = 1_000;
const UNIT = "tldr-tightbeam.service";

/** True when something accepts a connection on the daemon socket. Never rejects. */
export const probeSocket = (socketPath) =>
  new Promise((resolve) => {
    const socket = net.connect({ path: socketPath });
    const done = (up) => {
      socket.destroy();
      resolve(up);
    };
    socket.setTimeout(PROBE_TIMEOUT_MS, () => done(false));
    socket.once("connect", () => done(true));
    socket.once("error", () => done(false));
  });

/** Poll `probe` until it answers or `timeoutMs` passes. Resolves { up, waited_ms }; time is injectable. */
export async function waitForSocket({
  probe,
  timeoutMs = SELFCHECK_TIMEOUT_MS,
  pollMs = POLL_MS,
  now = Date.now,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
}) {
  const started = now();
  for (;;) {
    // eslint-disable-next-line no-await-in-loop -- a poll: each probe waits for the previous.
    const up = await probe().catch(() => false);
    const waited = now() - started;
    if (up || waited >= timeoutMs)
      return { up, waited_ms: up ? waited : timeoutMs };
    // eslint-disable-next-line no-await-in-loop -- a poll.
    await sleep(Math.min(pollMs, timeoutMs - waited));
  }
}

// What systemd reports for the unit: its main pid (ours to signal) and how the last run ended.
function unitFacts(run) {
  try {
    const out = run(
      "systemctl",
      [
        "--user",
        "show",
        "-p",
        "MainPID",
        "-p",
        "ExecMainStatus",
        "-p",
        "ExecMainCode",
        "-p",
        "Result",
        UNIT,
      ],
      { encoding: "utf8", timeout: 3_000 },
    );
    const get = (key) =>
      new RegExp(`^${key}=(.*)$`, "m").exec(out.stdout ?? "")?.[1];
    const mainPid = Number(get("MainPID"));
    return {
      mainPid: Number.isInteger(mainPid) && mainPid > 1 ? mainPid : null,
      last_exit: {
        status: get("ExecMainStatus"),
        code: get("ExecMainCode"),
        result: get("Result"),
      },
    };
  } catch {
    return { mainPid: null, last_exit: null };
  }
}

// The socket clients use: the runtime one when bound, else the legacy one.
const clientSocket = (stateRoot) => {
  const legacy = path.join(stateRoot, "tightbeam.sock");
  return boundRuntimeSocket(legacy) ?? legacy;
};

// In the state root the daemon owns: $XDG_RUNTIME_DIR was unreadable from the unit on a real host (EACCES).
export const markerPath = (stateRoot) =>
  path.join(stateRoot, "unit-selfcheck.marker");

// Marker I/O never fails the check: a healthy start stays healthy, and without a marker the start limit stops a loop.
function markerOp(op, log, file) {
  try {
    op();
  } catch (error) {
    log({
      level: "warn",
      event: "tightbeam_unit_selfcheck_marker_error",
      marker: file,
      code: error.code,
    });
  }
}

// A fresh marker means the previous check failed. Unreadable or stale counts as none.
function markerFresh(file, wallNow) {
  try {
    const age = wallNow() - fs.statSync(file).mtimeMs;
    // abs: a marker written this millisecond reads a hair in the future (float mtime vs integer now).
    return Math.abs(age) < MARKER_TTL_MS;
  } catch {
    return false;
  }
}

const logDefault = (fields) =>
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), ...fields })}\n`,
  );

/** Run the check. Resolves the exit code: 0 the socket answered, 1 it did not. Logs one line. */
export async function runSelfcheck({
  stateRoot,
  probe = () => probeSocket(clientSocket(stateRoot)),
  run = spawnSync,
  log = logDefault,
  marker,
  kill = (pid, signal) => process.kill(pid, signal),
  env = process.env,
  wallNow = Date.now,
  ...time
}) {
  const markerFile = marker ?? markerPath(stateRoot);
  const { up, waited_ms } = await waitForSocket({ probe, ...time });
  if (up) {
    markerOp(() => fs.rmSync(markerFile, { force: true }), log, markerFile);
    log({
      level: "info",
      event: "tightbeam_unit_selfcheck_ok",
      state_root: stateRoot,
      latency_ms: waited_ms,
    });
    return 0;
  }
  const facts = unitFacts(run);
  // systemd sets $MAINPID for ExecStartPost=; `systemctl --user show` from inside the unit returned nothing on a real host.
  const envPid = Number(env.MAINPID);
  const mainPid =
    Number.isInteger(envPid) && envPid > 1 ? envPid : facts.mainPid;
  const { last_exit } = facts;
  const final = markerFresh(markerFile, wallNow);
  const fields = {
    state_root: stateRoot,
    waited_ms,
    main_pid: mainPid,
    last_exit,
  };
  if (!final) {
    markerOp(
      () => fs.writeFileSync(markerFile, String(wallNow())),
      log,
      markerFile,
    );
    log({
      level: "warn",
      event: "tightbeam_unit_selfcheck_retry",
      ...fields,
      result: "unit will restart once",
    });
    return 1;
  }
  markerOp(() => fs.rmSync(markerFile, { force: true }), log, markerFile);
  // Log first: the signal ends the main process and systemd then stops this one.
  log({
    level: "error",
    event: "tightbeam_unit_selfcheck_failed",
    ...fields,
    result: mainPid
      ? "unit will fail"
      : "unit will keep restarting (no main pid)",
  });
  // shortcut: an unreadable MainPID leaves systemd's start limit (10 in 300 s) as the stop.
  if (mainPid)
    try {
      kill(mainPid, SELFCHECK_FINAL_SIGNAL);
    } catch (error) {
      log({
        level: "error",
        event: "tightbeam_unit_selfcheck_signal_failed",
        main_pid: mainPid,
        code: error.code,
      });
    }
  return 1;
}

function stateRootArg(argv) {
  const at = argv.indexOf("--state-root");
  return at === -1 ? undefined : argv[at + 1];
}

if (
  process.argv[1] &&
  path.basename(process.argv[1]) === "unit_selfcheck.mjs"
) {
  const stateRoot = stateRootArg(process.argv.slice(2));
  if (!stateRoot) {
    process.stderr.write("unit_selfcheck: --state-root is required\n");
    process.exit(2);
  }
  process.exit(await runSelfcheck({ stateRoot }));
}
