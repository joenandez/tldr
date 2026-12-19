// F34 (moved from retirement_executor.mjs; ac-jfv.204 added the second look): an interactive idle row whose owner already exited goes back to dead.
import { withTransaction } from "./db.mjs";
import { confirmedLiveness } from "./owner_absence.mjs";
import { ownerProcessTupleIssue } from "./owner_process_contract.mjs";

// F34: an interactive or unknown-mode endpoint that is idle while its
// recorded owner is already known gone was revived without an owner. A
// managed Codex app-server runs the next turn of a hosted thread (a queued
// message) after its TUI exited; that turn's own hooks mark the session busy
// and, at its Stop, idle. Nothing watches an owner that has already exited,
// so without this the session would sit `idle` forever, never resumable
// again: routing only enqueues for an idle interactive session. Back to
// `dead`, exactly where the exit left it, so the next message wakes it. Only
// when the second look (owner_absence.mjs) confirms the owner gone: a marker
// left by a false exit (ac-jfv.204) belongs to a live owner, and one snapshot
// missing it proves nothing. A turn in progress (`busy`) is never touched, and neither is a headless
// session (`non_interactive` idle is already resumable on its own branch).
export const REVIVED_IDLE_ENDPOINTS = `
  SELECT id, runtime, launch_mode, process_generation, owner_process_pid, owner_process_start_identity,
         owner_process_group_id, owner_process_capture_source, owner_process_generation
    FROM endpoints
   WHERE state = 'idle'
     AND launch_mode IS NOT 'non_interactive'
     AND provider_session_id IS NOT NULL
     AND owner_process_pid IS NOT NULL
     AND owner_process_exited_at IS NOT NULL
     AND owner_process_generation = process_generation`;

export async function returnRevivedIdleToDead(context, summary, processes) {
  const db = context.db;
  // Same tuple check as the watched rows: an invalid stored pid (0 signals the process group) is never probed.
  const rows = db
    .prepare(REVIVED_IDLE_ENDPOINTS)
    .all()
    .filter(
      (row) =>
        ownerProcessTupleIssue(row, {
          runtime: row.runtime,
          processGeneration: row.process_generation,
        }) === null,
    );
  if (rows.length === 0 || !processes.confirm) return; // no second look, no proof
  const confirmed = await processes.confirm(
    rows.map((row) => row.owner_process_pid),
  );
  for (const row of rows) {
    if (confirmedLiveness(row, confirmed) !== "gone") continue;
    const changed = withTransaction(
      db,
      () =>
        db
          .prepare(
            `UPDATE endpoints SET state = 'dead'
        WHERE id = ? AND state = 'idle' AND process_generation = ? AND launch_mode IS ?
          AND owner_process_pid = ? AND owner_process_start_identity = ?
          AND owner_process_exited_at IS NOT NULL AND owner_process_generation = process_generation`,
          )
          .run(
            row.id,
            row.process_generation,
            row.launch_mode,
            row.owner_process_pid,
            row.owner_process_start_identity,
          ).changes === 1,
    );
    if (!changed) continue;
    summary.died += 1;
    context.logger?.info?.({
      event: "owner_process_exit_reconciled",
      params: {
        endpoint_id: row.id,
        runtime: row.runtime,
        launch_mode: row.launch_mode,
        process_generation: row.process_generation,
        owner_process_pid: row.owner_process_pid,
        from_state: "idle",
      },
      result: {
        to_state: "dead",
        path: "interactive_revived_idle_returns_dead",
      },
      status: "ok",
    });
  }
}
