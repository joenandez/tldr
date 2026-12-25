import { dirname } from "node:path";
import { mkdirSync } from "node:fs";
import { writeJsonAtomic } from "./store.mjs";

function activeCauseFor(causes) {
  return (
    Object.entries(causes).find(([, entry]) => entry?.quarantined)?.[0] || null
  );
}

// A dispatch failure can be hard (spawn_failed): one good tick does not prove it
// gone, so only these dispatch causes clear on success.
const DISPATCH_RECOVERABLE_CAUSES = new Set([
  "daemon_phase_timeout",
  "daemon_phase_failed",
  "runtime_store_locked",
  "ReferenceError",
  "daemon_phase_aborted",
  "ENOSPC",
  "20",
]);

// Older records can lack these fields; their key is "<phase>:<cause>".
function recovered([key, entry], phase) {
  const [keyPhase, ...keyCause] = key.split(":");
  const cause = String(entry?.cause ?? keyCause.join(":"));
  return (
    (entry?.phase || keyPhase) === phase &&
    (phase !== "dispatch_launch" || DISPATCH_RECOVERABLE_CAUSES.has(cause))
  );
}

// Called when a phase succeeds: drops its recorded causes.
export function clearRecoveredPhaseCauses({
  daemonInstanceId = null,
  phase,
  quarantine,
  quarantinePath,
  now,
}) {
  const all = Object.entries(quarantine?.causes || {});
  const kept = all.filter((record) => !recovered(record, phase));
  if (kept.length === all.length) return;
  const causes = Object.fromEntries(kept);
  const activeCause = activeCauseFor(causes);
  mkdirSync(dirname(quarantinePath), { recursive: true });
  writeJsonAtomic(quarantinePath, {
    version: "1.0",
    active: Boolean(activeCause),
    active_cause: activeCause,
    daemon_instance_id:
      daemonInstanceId || quarantine.daemon_instance_id || null,
    updated_at: now(),
    causes,
  });
}
