import { readFileSync, realpathSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";

// An old immutable install snapshot must not re-pin a Helm launchd service to
// itself while another snapshot is the active install (ac-498gc). The active
// install is the one record ~/.tldr-agents/active-runtime.json (runtime_root).
const SNAPSHOT_RE =
  /^(.*[\\/]local-release[\\/]snapshots[\\/][^\\/]+)(?:[\\/]|$)/;

function real(path) {
  const resolved = resolve(path);
  try {
    return realpathSync(resolved);
  } catch {
    return resolved;
  }
}

function activeRuntimeRoot(home) {
  try {
    const root = JSON.parse(
      readFileSync(join(home, ".tldr-agents", "active-runtime.json"), "utf8"),
    ).runtime_root;
    return typeof root === "string" && root ? root : null;
  } catch {
    return null; // absent or unreadable: behave as before
  }
}

// Returns null when the self-heal may proceed, else the refusal details.
export function staleSnapshotRefusal(schedulerScriptPath, home = homedir()) {
  const match = SNAPSHOT_RE.exec(real(schedulerScriptPath));
  if (!match) return null;
  const active = activeRuntimeRoot(home);
  if (!active) return null;
  const callerSnapshot = match[1];
  const activeRoot = real(active);
  return callerSnapshot === activeRoot
    ? null
    : { caller_snapshot: callerSnapshot, active_runtime_root: activeRoot };
}

// Throws a coded error (and logs one event) when the caller is a stale snapshot.
export function assertNotStaleSnapshot(schedulerScriptPath, label, log) {
  const refusal = staleSnapshotRefusal(schedulerScriptPath);
  if (!refusal) return;
  const params = { label, ...refusal };
  (log || ((line) => process.stderr.write(`${line}\n`)))(
    JSON.stringify({
      ts: new Date().toISOString(),
      level: "warn",
      event: "helm_service_self_heal_refused",
      params,
      status: "refused",
    }),
  );
  const err = new Error(
    `${label} is missing and this process runs from stale snapshot ${refusal.caller_snapshot}; active install is ${refusal.active_runtime_root}. Refusing to re-pin it.`,
  );
  err.code = "stale_snapshot_self_heal_refused";
  err.details = params;
  err.exitCode = 1;
  throw err;
}
