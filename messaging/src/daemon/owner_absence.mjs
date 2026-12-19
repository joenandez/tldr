// ac-jfv.204 (P0): a second look at owners one `ps -A` snapshot did not show alive. Under heavy
// process churn a snapshot that exits cleanly has missed live rows (live 2026-11-29: 10 of 21 live
// headless owners), and an exit written from it ends a live owner's custody.

import { withTransaction } from "./db.mjs";
import {
  ownerProcessLiveness,
  ownerProcessTupleIssue,
} from "./owner_process_contract.mjs";
import { liveEntry } from "./process_table.mjs";

/** True only when the kernel says no process has this pid (ESRCH); EPERM and success mean it exists. */
function pidIsAbsent(killFn, pid) {
  try {
    killFn(pid, 0);
    return false;
  } catch (error) {
    return error?.code === "ESRCH";
  }
}

/**
 * Map<pid, entry | null>: null when the kernel has no such pid (no spawn), else the targeted
 * `ps -p` row for the caller to compare identity. A pid with neither answer is left out:
 * unknown, never gone.
 */
export async function confirmOwnerAbsence(
  pids,
  { targetedRows, killFn = process.kill },
) {
  const list = [...new Set(pids)];
  const answer = new Map(
    list.filter((pid) => pidIsAbsent(killFn, pid)).map((pid) => [pid, null]),
  );
  const present = list.filter((pid) => !answer.has(pid));
  if (present.length === 0) return answer;
  const listed = await targetedRows(present);
  for (const pid of present)
    if (listed.has(pid)) answer.set(pid, listed.get(pid));
  return answer;
}

// ac-jfv.204: one snapshot's 'gone' moves no custody until a targeted look agrees; unknown waits (pending).
export async function secondLook(processes, row, liveness) {
  if (liveness !== "gone") return liveness;
  if (!processes.confirm) return "pending"; // fail closed: no second look, no proof
  const verdict = confirmedLiveness(
    row,
    await processes.confirm([row.owner_process_pid]),
  );
  return verdict === "unknown" ? "pending" : verdict;
}

// ac-jfv.204: rows whose exit is recorded but whose recorded owner the snapshot shows alive.
export const EXITED_OWNERS_IN_SNAPSHOT = `
  SELECT id, state, runtime, launch_mode, process_generation, owner_process_pid, owner_process_start_identity,
         owner_process_group_id, owner_process_capture_source, owner_process_generation, owner_process_exited_at
    FROM endpoints
   WHERE state IN ('idle', 'busy', 'dead')
     AND provider_session_id IS NOT NULL
     AND owner_process_exited_at IS NOT NULL
     AND owner_process_generation = process_generation
     AND owner_process_pid IN (SELECT value FROM json_each(?))`;

// A false exit is cleared on the next pass whose snapshot shows its owner alive. A snapshot misses a live
// owner at about 1 in 2 under the worst load seen (10 of 21, 2026-11-29), so 30 passes of the 10 s reconcile
// interval leave a miss streak odds near 2^-30. Only a marker this recent keeps `ps -A` running with nothing
// else watched; older markers are cleared whenever a pass runs for another reason.
export const EXIT_CLEAR_WINDOW_MS = 5 * 60_000;
export const recentExitCutoff = (now) =>
  new Date(now.getTime() - EXIT_CLEAR_WINDOW_MS).toISOString();

export const ANY_EXITED_OWNER = `
  SELECT 1 FROM endpoints
   WHERE state IN ('idle', 'busy', 'dead') AND provider_session_id IS NOT NULL
     AND owner_process_exited_at > ? AND owner_process_generation = process_generation
   LIMIT 1`;

/**
 * ac-jfv.204: an exit recorded for an owner the snapshot now shows alive (same pid, same
 * start identity) was false. Only the marker is cleared: state is left as is, so the
 * owner's own hooks keep moving it, and a dead row is watched again for a real exit.
 */
export function clearFalseExits(context, { snapshot, isStale, summary }) {
  const rows = context.db
    .prepare(EXITED_OWNERS_IN_SNAPSHOT)
    .all(JSON.stringify([...snapshot.keys()]))
    .filter(
      (row) =>
        ownerProcessTupleIssue(row, {
          runtime: row.runtime,
          processGeneration: row.process_generation,
        }) === null &&
        ownerProcessLiveness(
          row,
          liveEntry(snapshot, row.owner_process_pid),
        ) === "alive",
    );
  for (const row of rows) {
    if (!clearExitMarker(context.db, row, isStale)) continue;
    summary.cleared += 1;
    context.logger?.warn?.({
      event: "owner_process_exit_cleared",
      params: {
        endpoint_id: row.id,
        runtime: row.runtime,
        launch_mode: row.launch_mode,
        state: row.state,
        owner_process_pid: row.owner_process_pid,
      },
      result: { recorded_exit_at: row.owner_process_exited_at },
      status: "ok",
    });
  }
}

// CAS on the full owner tuple, state, generation and the exact recorded exit; never from a stale snapshot.
function clearExitMarker(db, row, isStale) {
  return withTransaction(
    db,
    () =>
      !isStale() &&
      db
        .prepare(
          `UPDATE endpoints SET owner_process_exited_at = NULL
      WHERE id = ? AND state = ? AND process_generation = ?
        AND owner_process_pid = ? AND owner_process_start_identity = ? AND owner_process_group_id = ?
        AND owner_process_capture_source = ? AND owner_process_generation = process_generation
        AND owner_process_exited_at = ?`,
        )
        .run(
          row.id,
          row.state,
          row.process_generation,
          row.owner_process_pid,
          row.owner_process_start_identity,
          row.owner_process_group_id,
          row.owner_process_capture_source,
          row.owner_process_exited_at,
        ).changes === 1,
  );
}

/**
 * ac-jfv.204: one `ps -A` snapshot's absence is not an exit. Owners it shows gone get one
 * targeted look; null when nothing needs one. A `processes` seam without `confirm` answers nothing, so
 * every gone owner stays unconfirmed (fail closed).
 */
export async function confirmAbsence(
  context,
  { processes, snapshot, watched },
) {
  const gone = watched.filter(
    (row) =>
      ownerProcessLiveness(row, liveEntry(snapshot, row.owner_process_pid)) ===
      "gone",
  );
  if (gone.length === 0) return null;
  const confirmed = processes.confirm
    ? await processes.confirm(gone.map((row) => row.owner_process_pid))
    : new Map();
  const overturned = gone.filter(
    (row) => confirmedLiveness(row, confirmed) !== "gone",
  );
  if (overturned.length > 0) {
    context.logger?.warn?.({
      event: "owner_process_absence_unconfirmed",
      params: {
        absent: gone.length,
        pids: overturned.slice(0, 20).map((row) => row.owner_process_pid),
      },
      result: {
        alive: overturned.filter(
          (row) => confirmedLiveness(row, confirmed) === "alive",
        ).length,
        unknown: overturned.filter(
          (row) => !confirmed.has(row.owner_process_pid),
        ).length,
      },
      status: "skipped",
    });
  }
  return confirmed;
}

/** 'gone' only on proof: the kernel has no such pid (null), or the pid is a zombie or another process; unknown otherwise. */
export function confirmedLiveness(row, confirmed) {
  if (!confirmed.has(row.owner_process_pid)) return "unknown";
  return ownerProcessLiveness(row, liveEntry(confirmed, row.owner_process_pid));
}
