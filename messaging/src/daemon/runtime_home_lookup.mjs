// tldr-40: which Academy homes to ask the directory about, the asking, and the resumer tick that carries the answers.

import fs from "node:fs";

import { lookupAcademyAgentAt } from "../integrations/academy_directory.mjs";
import { isSafeSessionId } from "../protocol/session_paths.mjs";
import { createRuntimeRegistry } from "../runtimes/registry.mjs";
import {
  selectablePendingSql,
  selectableRuntimes,
} from "./resume_candidate.mjs";
import { liveResumeChildFor } from "./resume_children.mjs";
import { ownerRecentlyAlive } from "./resumer.mjs";
import { liveRunHost } from "./run_input.mjs";

const LOOKUP_TIMEOUT_MS = 5000;
const MAX_HOMES_PER_TICK = 200;
export const homeKey = (name, cwd) => `${name}\0${cwd}`;
export const isDirectory = (cwd) => {
  try {
    return fs.statSync(cwd).isDirectory();
  } catch {
    return false;
  }
};

// Academy homes with a wake this tick can launch (the resumer's selectable rule, minus held endpoints): held wakes cost no lookup.
export function academyHomesWithPendingWake(
  context,
  { now = new Date() } = {},
) {
  const registry =
    context.runtimeRegistry ??
    createRuntimeRegistry({ stateRoot: context.stateRoot });
  const selectable = selectablePendingSql(
    "r",
    selectableRuntimes(registry),
    now.toISOString(),
  );
  // The held-wake filters run before the bound, so wakes held by a live owner, child or run host never crowd out other homes.
  const rows = context.db
    .prepare(
      `SELECT e.academy_agent_name AS name, r.authority_reference AS cwd, r.endpoint_id AS endpoint_id, r.session_id AS session_id
         FROM resume_requests r JOIN endpoints e ON e.id = r.endpoint_id
        WHERE ${selectable.sql} AND e.academy_agent_name IS NOT NULL AND r.authority_reference IS NOT NULL
        ORDER BY r.created_at, r.id`,
    )
    .iterate(...selectable.params);
  const homes = new Map();
  for (const row of rows) {
    if (homes.size >= MAX_HOMES_PER_TICK) break;
    if (isLookupWorthy(context, row, now))
      homes.set(homeKey(row.name, row.cwd), { name: row.name, cwd: row.cwd });
  }
  return [...homes.values()];
}

// A gone folder keeps its cwd_not_found refusal; a wake a live owner, child or run host holds needs no answer yet. The session is the
// request's own (r.session_id), the resumer's run-host rule.
function isLookupWorthy(context, row, now) {
  return (
    isDirectory(row.cwd) &&
    !ownerRecentlyAlive(context, row.endpoint_id, now.getTime()) &&
    !liveResumeChildFor(context, row.endpoint_id) &&
    !(
      context.stateRoot &&
      isSafeSessionId(row.session_id) &&
      liveRunHost(context.stateRoot, row.session_id)
    )
  );
}

// One lookup per home for the tick that follows; a failure is kept as {error}, never thrown.
export async function lookUpHomes(context, homes) {
  const lookup = context.lookupAcademyAgentAt ?? lookupAcademyAgentAt;
  const found = await Promise.all(
    homes.map(async ({ name, cwd }) => {
      try {
        const { runtime } = await lookup(name, cwd, {
          signal: AbortSignal.timeout(LOOKUP_TIMEOUT_MS),
        });
        return [homeKey(name, cwd), { runtime }];
      } catch (error) {
        return [homeKey(name, cwd), { error }];
      }
    }),
  );
  return new Map(found);
}

// The resumer's interval tick: runs at once, looks Academy homes up in the background, runs the answered tick after; nothing after stop().
export function homeAwareTick(context, runTick) {
  const state = { stopped: false, lookingUp: false };
  const lookUp = (homes) => {
    state.lookingUp = true;
    lookUpHomes(context, homes).then((found) => {
      state.lookingUp = false;
      if (!state.stopped) runTick(found);
    });
  };
  const tick = () => {
    if (!state.stopped) {
      let homes = []; // a failed read leaves every Academy wake deferred this tick, never launched on a stored runtime
      if (!state.lookingUp) {
        try {
          homes = academyHomesWithPendingWake(context);
        } catch (err) {
          context.logger?.error({
            event: "resume_home_read_failed",
            message: err.message,
            stack: err.stack,
          });
        }
      }
      runTick(new Map());
      if (homes.length > 0) lookUp(homes);
    }
  };
  return {
    tick,
    stop: () => {
      state.stopped = true;
    },
  };
}

// True when the home is confirmed on the request's stored runtime (or has no folder to ask): only then does a stored-runtime wake plan run.
export function homeKeepsRuntime({ request, liveRuntimes, registry }) {
  const runtime = liveRuntimes.get(
    homeKey(request.academy_agent_name, request.authority_reference),
  )?.runtime;
  return (
    !isDirectory(request.authority_reference) ||
    (Boolean(runtime) &&
      registry.get(runtime)?.id ===
        (registry.get(request.runtime)?.id ?? request.runtime))
  );
}
