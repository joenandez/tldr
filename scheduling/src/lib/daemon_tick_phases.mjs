// Daemon tick phase helpers split from daemon.mjs: the in-phase
// progress heartbeat throttle and the health_projection phase body.
import { existsSync } from "node:fs";
import {
  projectHealthStreamState,
  trackHealthTransition,
} from "./activity_stream.mjs";
import {
  loadHealthStateBatch,
  retainHealthStateKeys,
  saveHealthStateBatch,
} from "./health_state.mjs";
import { runtimeHealth } from "./runtime.mjs";
import { listRegisteredScopesLegacy } from "./scopes.mjs";
import {
  loadRuntime,
  readJsonIfExists,
  resolveScope,
  scopesRegistryPath,
} from "./store.mjs";

// In-phase heartbeats: a per-scope loop used to write daemon/progress.json
// once per scope per tick; now at most once per interval, well inside the
// window after which readers call a running phase stuck.
// Readers call a running phase stuck when its heartbeat is older than this.
export const DAEMON_PROGRESS_STALE_AFTER_MS = 15000;
// 15 s stale - 13 s margin = at most one heartbeat write every 2 s.
const PROGRESS_HEARTBEAT_STALE_MARGIN_MS = 13000;

export function daemonProgressStaleAfterMs() {
  return Number(
    process.env.HELM_DAEMON_PROGRESS_STALE_MS || DAEMON_PROGRESS_STALE_AFTER_MS,
  );
}

export function progressHeartbeatIntervalMs(
  staleAfterMs = daemonProgressStaleAfterMs(),
) {
  return Math.max(0, staleAfterMs - PROGRESS_HEARTBEAT_STALE_MARGIN_MS);
}

// Returns heartbeat(metadata): the first call in a phase always writes, later
// ones at most once per interval. Phase start and end write separately.
export function createPhaseHeartbeat({ clock, write }) {
  const intervalMs = progressHeartbeatIntervalMs();
  let lastWriteMs = null;
  return (metadata = {}) => {
    const at = clock();
    if (lastWriteMs !== null && at - lastWriteMs < intervalMs) return null;
    lastWriteMs = at;
    return write(metadata);
  };
}

// health_projection: project each registered scope's runtime health into
// health-state.json and emit transitions; one batched read and at most one
// write per tick.
// Prune keys of unregistered scopes only from a registry file that parses:
// an unreadable scopes.json reads as empty.
function pruneUnregisteredKeys(batch, registry) {
  if (!Array.isArray(readJsonIfExists(scopesRegistryPath(), null)?.scopes)) {
    return;
  }
  const registered = new Set(
    registry.map((entry) => `scope:${entry.scope_id}`),
  );
  retainHealthStateKeys(
    batch,
    (key) => !key.startsWith("scope:") || registered.has(key),
  );
}

function projectScope(entry, { service, instanceId, healthBatch }) {
  if (!existsSync(entry.cwd)) return;
  const scope = resolveScope({ cwd: entry.cwd });
  const health = runtimeHealth(
    loadRuntime(scope),
    service,
    entry.registered_at || null,
  );
  const streamState = projectHealthStreamState(health);
  if (!streamState) return;
  trackHealthTransition(`scope:${entry.scope_id}`, streamState, {
    healthBatch,
    daemon_instance_id: instanceId,
    scope_id: entry.scope_id,
    cwd: entry.cwd,
    reason: health.reason,
    metadata: {
      dispatch_stale_seconds: health.dispatch_stale_seconds ?? null,
    },
  });
}

export function projectRegisteredScopeHealth({
  heartbeat,
  service,
  instanceId,
}) {
  const registry = listRegisteredScopesLegacy();
  const healthBatch = loadHealthStateBatch();
  pruneUnregisteredKeys(healthBatch, registry);
  try {
    for (const entry of registry) {
      heartbeat({ scope_id: entry.scope_id });
      projectScope(entry, { service, instanceId, healthBatch });
    }
  } finally {
    saveHealthStateBatch(healthBatch);
  }
}
