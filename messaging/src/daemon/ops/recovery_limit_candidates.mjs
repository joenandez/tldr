// tldr-7 `recovery limit-ended`: which endpoints a slice of the survey looks at.

import { runtimeSpellings } from "./channel_reply_mirror.mjs";
import {
  IN_FLIGHT_SQL,
  REPLACED_SQL,
  configEnv,
} from "./recovery_limit_resume_command.mjs";

export const RUNTIMES = ["claude-code", "codex"];

// An open attempt or delegation in this endpoint's custody: the cheap superset of `heldWork`, which only the few
// endpoints that have one are asked (the scan covers hundreds of idle ones).
const OPEN_NODE_SQL = `EXISTS (SELECT 1 FROM obligations o WHERE o.custodian_endpoint_id = e.id
                           AND o.role IN ('attempt', 'delegation') AND o.status = 'open')`;

// The same set as a list, which SQLite can drive from the few open nodes instead of testing every endpoint.
const OPEN_CUSTODIANS_SQL = `SELECT o.custodian_endpoint_id FROM obligations o
                           WHERE o.role IN ('attempt', 'delegation') AND o.status = 'open'`;

// Endpoints worth a look: they hold open work, or were active since the episode began (the bounded scan for
// "stopped, nothing open"). Only those that name a provider session can have a transcript.
export function candidateEndpoints(db, query) {
  const { runtime, sinceIso, roots, after = "", limit = -1, onlyOpen } = query;
  const spellings = (runtime ? [runtime] : RUNTIMES).flatMap(runtimeSpellings);
  const scope = onlyOpen
    ? `e.id IN (${OPEN_CUSTODIANS_SQL})`
    : `(e.updated_at >= ? OR ${OPEN_NODE_SQL})`;
  const scopeArgs = onlyOpen ? [] : [sinceIso];
  return db
    .prepare(
      `SELECT e.id, e.runtime, e.provider_session_id, e.authority_reference, e.launch_mode, e.state,
              e.owner_process_pid, e.owner_process_exited_at, e.owner_launch_token, e.owner_process_start_identity,
              ${REPLACED_SQL} AS replaced, ${IN_FLIGHT_SQL} AS in_flight, ${OPEN_NODE_SQL} AS has_open_node
         FROM endpoints e
        WHERE e.provider_session_id IS NOT NULL AND e.runtime IN (${spellings.map(() => "?").join(", ")})
          AND ${scope}
          AND e.id > ?
        ORDER BY e.id LIMIT ?`,
    )
    .all(...spellings, ...scopeArgs, after, limit)
    .map((row) => ({ ...row, config_env: configEnv(row.runtime, roots) }));
}
