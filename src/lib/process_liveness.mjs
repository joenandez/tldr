import { spawnSync } from "node:child_process";

export function isProcessAlive(pid, { spawnSyncImpl = spawnSync } = {}) {
  const numericPid = Number(pid);
  if (!Number.isFinite(numericPid) || numericPid <= 0) return false;

  try {
    process.kill(numericPid, 0);
  } catch (err) {
    if (err?.code !== "EPERM") return false;
  }

  const stat = processStat(numericPid, spawnSyncImpl);
  if (stat && /^Z/i.test(stat)) return false;
  return true;
}

// Opportunity #4 (reliability review 2026-06-11): identity-verified liveness.
// `isProcessAlive` alone cannot distinguish the original process from an
// unrelated one that reused its PID — the wrong-kill / runaway-daemon class
// (COE-2026-05-05, 05-23). When start-time evidence was captured at spawn,
// require it to match before declaring "the process we launched is alive".
// Inconclusive reads (no captured evidence, or ps unavailable right now)
// resolve to "same" so a transient ps failure can never trigger a false
// kill or a false orphan-reap of a healthy run.
export function isSameProcessAlive(
  pid,
  capturedStartTime,
  { spawnSyncImpl = spawnSync } = {},
) {
  if (!isProcessAlive(pid, { spawnSyncImpl })) return false;
  if (!capturedStartTime) return true;
  const evidence = processStartEvidence(pid, { spawnSyncImpl });
  if (!evidence.start_time) return true;
  if (evidence.start_time === capturedStartTime) return true;
  // A record written before the fixed-env capture holds this env's lstart;
  // matching it too only ever errs toward "alive".
  return psField(pid, "lstart", { spawnSyncImpl }) === capturedStartTime;
}

// `ps -o lstart` prints in the caller's TZ and locale; a fixed env makes one
// process read the same from a launchd daemon, a unit, or a user shell.
const STABLE_PS_ENV = { ...process.env, LC_ALL: "C", TZ: "UTC" };

// One `ps -o <field>=` read; null when ps fails or prints nothing.
function psField(pid, field, { spawnSyncImpl, env = process.env }) {
  try {
    const result = spawnSyncImpl("ps", ["-o", `${field}=`, "-p", String(pid)], {
      encoding: "utf8",
      env,
    });
    if (result?.status !== 0) return null;
    return String(result?.stdout || "").trim() || null;
  } catch {
    return null;
  }
}

export function processStartEvidence(pid, { spawnSyncImpl = spawnSync } = {}) {
  const numericPid = Number(pid);
  if (!Number.isFinite(numericPid) || numericPid <= 0) {
    return { pid: numericPid, alive: false, start_time: null };
  }
  const alive = isProcessAlive(numericPid, { spawnSyncImpl });
  if (!alive) return { pid: numericPid, alive: false, start_time: null };
  return {
    pid: numericPid,
    alive: true,
    start_time: psField(numericPid, "lstart", {
      spawnSyncImpl,
      env: STABLE_PS_ENV,
    }),
  };
}

export function processParentPid(pid, { spawnSyncImpl = spawnSync } = {}) {
  const numericPid = Number(pid);
  if (!Number.isFinite(numericPid) || numericPid <= 0) return null;
  const parsed = Number(psField(numericPid, "ppid", { spawnSyncImpl }));
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
}

function processStat(pid, spawnSyncImpl) {
  return psField(pid, "stat", { spawnSyncImpl });
}
