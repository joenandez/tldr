// The runtime ledger part of the retention sweep: a row per run would otherwise
// stay forever.
import { withRuntimeStore } from "./runtime_store.mjs";
import {
  sleepMsSync,
  withRuntimeStoreTransactionRetry,
} from "./runtime_store_retry.mjs";

export const DEFAULT_RETAIN_DAYS = Number(process.env.HELM_RETAIN_DAYS || 30);

const TERMINAL_RUN_STATUSES = [
  "succeeded",
  "failed",
  "skipped",
  "interrupted",
  "timed_out",
  "quarantined",
];

const TERMINAL_EFFECT_STATUSES = [
  "accepted",
  "failed_definite",
  "suppressed_duplicate",
  "dry_run",
  "blocked",
];

// Rows per delete transaction. Live dispatch writes to the same store with a
// 5 s busy timeout, so no single delete may hold the write lock for long.
export const LEDGER_PRUNE_BATCH = 100;
const LEDGER_PRUNE_PAUSE_MS = 50;
const LEDGER_PRUNE_RETRY_MS = 60_000;

function pruneLedgerTable({ home, table, key, age, statuses, cutoffIso }) {
  const expired = `status IN (${statuses.map(() => "?").join(",")}) AND ${age} < ?`;
  const keys = withRuntimeStore({ home }, (db) =>
    db
      .prepare(`SELECT ${key} AS id FROM ${table} WHERE ${expired}`)
      .all(...statuses, cutoffIso),
  ).map((row) => row.id);
  let deleted = 0;
  for (let at = 0; at < keys.length; at += LEDGER_PRUNE_BATCH) {
    if (at > 0) sleepMsSync(LEDGER_PRUNE_PAUSE_MS); // Let waiting writers in.
    const batch = keys.slice(at, at + LEDGER_PRUNE_BATCH);
    const outcome = withRuntimeStoreTransactionRetry(
      { home },
      {
        retryMs: LEDGER_PRUNE_RETRY_MS,
        context: { stage: `retention_prune_${table}` },
      },
      (db) => {
        const remove = db.prepare(
          `DELETE FROM ${table} WHERE ${key} = ? AND ${expired}`,
        );
        return batch.reduce(
          (count, id) =>
            count + Number(remove.run(id, ...statuses, cutoffIso).changes),
          0,
        );
      },
    );
    if (!outcome.ok) throw outcome.error;
    deleted += outcome.value;
  }
  return deleted;
}

// Delete terminal ledger rows older than the window. Active /
// pending rows are never touched regardless of age. run_attempts cascade
// with their logical run (FK ON DELETE CASCADE, foreign_keys=ON).
// Each batch commits by itself, so a killed prune keeps what it deleted.
// SQLite reuses the freed pages; a VACUUM would lock out dispatch for seconds.
export function pruneRuntimeLedgerForRetention({
  home,
  retainDays = DEFAULT_RETAIN_DAYS,
  now = Date.now(),
} = {}) {
  const cutoffIso = new Date(now - retainDays * 86400_000).toISOString();
  return {
    ledger_runs_deleted: pruneLedgerTable({
      home,
      table: "logical_runs",
      key: "logical_run_key",
      age: "COALESCE(finished_at, updated_at)",
      statuses: TERMINAL_RUN_STATUSES,
      cutoffIso,
    }),
    ledger_effects_deleted: pruneLedgerTable({
      home,
      table: "outbound_effects",
      key: "side_effect_key",
      age: "updated_at",
      statuses: TERMINAL_EFFECT_STATUSES,
      cutoffIso,
    }),
  };
}
