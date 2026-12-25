// The evidence a wake plan reads: the identity index (who owns a session), the origin job, and the
// Academy home. Each returns a typed problem or hold, never a guess.

import { realpathSync } from "node:fs";
import { join, resolve } from "node:path";

import { corruptKind, readRowsLenient } from "./session_identity_rows.mjs";
import { loadJobsReadOnly, scopeHash } from "./store.mjs";

const hold = (reason, detail = null) => ({ kind: "hold", reason, detail });

export const canon = (path) => {
  try {
    return realpathSync.native(path);
  } catch {
    return resolve(path);
  }
};

function defaultReadJob({ scopeId, jobId, helmHome }) {
  const scope = {
    storage_root: join(helmHome, "workspaces", scopeHash(scopeId)),
  };
  return loadJobsReadOnly(scope).find((job) => job?.id === jobId) ?? null;
}

// The origin job must still exist and be enabled. A directory error is a refusal too: nothing proves the home.
export function jobProblem({ ref, deps, helmHome }) {
  let job;
  try {
    job = (deps.readJob ?? defaultReadJob)({
      scopeId: ref.scope_id,
      jobId: ref.job_id,
      helmHome,
    });
  } catch (error) {
    return `job_unreadable:${error?.code ?? error?.name ?? "error"}`;
  }
  return jobGone(job);
}

// A once job that fired is disabled by the evaluator (next_run_at null), not by a pause: its session stays wakeable.
// shortcut: a once job paused after it fired reads the same; upgrade when pause records its own flag.
const onceJobDone = (job) =>
  job.schedule?.type === "once" && !job.state?.next_run_at;

const jobDisabled = (job) => job.state?.enabled === false && !onceJobDone(job);

function jobGone(job) {
  if (!job) return "job_deleted";
  return jobDisabled(job) ? "job_disabled" : null;
}

// The Academy home must still be the saved folder. `deps.academyHome(name, dir)` is synchronous: {cwd, runtime} when the
// directory confirms it, null when nothing could be confirmed (never launches), a throw when the directory refused.
function homeConfirmed(home, row) {
  if (row === null) return "home_unconfirmed";
  return canon(row.cwd) === canon(home.dir) ? null : "academy_home_moved";
}

export function homeProblem({ home, deps }) {
  if (home.kind !== "academy") return null;
  try {
    return homeConfirmed(
      home,
      deps.academyHome?.(home.agent, home.dir) ?? null,
    );
  } catch (error) {
    return `academy_lookup_refused:${error?.code ?? "refused"}`;
  }
}

// The one owner run of a session named in the index, or a typed hold. `sessionId` is a non-empty string: a null id
// would match rows that have none, and the text "null" in a corrupt line.
// An unreadable index proves nothing about an endpoint with no Helm marker: it launches as before (messaging never
// stops on a broken Helm file). shortcut: endpoints registered before the marker existed carry none, so a Helm
// session among them launches unchecked while the index is unreadable; this narrows as old endpoints re-register.
// The hold for an index that is unreadable or holds a corrupt row naming the session, else null.
function corruptHold(all, sessionId) {
  if (all === null) return indexHold({ kind: "unreadable" });
  const naming = all.filter(
    (row) => row.unparsed && row.raw.includes(sessionId),
  );
  return naming.length > 0
    ? indexHold({ kind: corruptKind(all, naming) })
    : null;
}

function rowsHold(rows, runs) {
  if (runs.size > 1) return hold("ambiguous", "session_in_several_runs");
  return rows.length > 0 && runs.size === 0
    ? hold("identity_unconfirmed", "no_resolved_row")
    : null;
}

export function ownerOf({ path, sessionId, runId }) {
  const named = typeof sessionId === "string" && sessionId !== "";
  const all = named ? readRowsLenient(path) : null;
  if (!named || (all === null && !runId)) return { none: true };
  const corrupt = corruptHold(all, sessionId);
  if (corrupt) return { hold: corrupt };
  const rows = all.filter(
    (row) => !row.unparsed && row.session_id === sessionId,
  );
  const resolved = rows.filter((row) => row.status === "resolved");
  const runs = new Set(
    resolved.map((row) => `${row.run_id}\u0000${row.job_id}`),
  );
  return {
    hold: rowsHold(rows, runs),
    none: rows.length === 0,
    runId: resolved[0]?.run_id,
  };
}

// The hold for an index lookup that could not answer: `found.kind` says why (unreadable | torn_tail | corrupt_row).
export const indexHold = (found) =>
  hold(
    "index_corrupt",
    { torn_tail: "torn_last_line", corrupt_row: "row_names_session" }[
      found.kind
    ] ?? "index_unreadable",
  );

// Holds that can clear on their own (a torn or briefly unreadable index, a defaults file that cannot be read right now, a
// directory or jobs file that could not answer yet): the resumer leaves the request pending, writing nothing. A corrupt
// row elsewhere in the index does not heal, and neither does a readable defaults file that differs from the stamp: that
// one fails the wake, so the sender sees it.
const clears = ({ reason, detail }) =>
  (reason === "index_corrupt" && detail !== "row_names_session") ||
  (reason === "defaults_changed" && detail?.startsWith("unreadable:")) ||
  (reason === "revoked" &&
    (detail === "home_unconfirmed" || detail?.startsWith("job_unreadable:")));
export const markTransient = (plan) =>
  plan.kind === "hold" && clears(plan) ? { ...plan, transient: true } : plan;
