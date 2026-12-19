// Restore floor (acad-54): `tldr-relay restored --db <path>` runs once after a restore, before `serve`.
// A restored backup may have lost the newest rows, including epoch and seq allocations; the floor keeps
// every NEW epoch/seq above anything issued before the loss. Existing rows are never bumped.
// relay_meta is created here (additive); epochFloor reads 0 on a relay that was never restored.
import { DatabaseSync } from "node:sqlite";
import { openStore } from "./store.mjs";

const META =
  "CREATE TABLE IF NOT EXISTS relay_meta (key TEXT PRIMARY KEY, value TEXT)";
const hasTable = (db, name) =>
  db
    .prepare(
      "SELECT 1 AS x FROM sqlite_master WHERE type = 'table' AND name = ?",
    )
    .get(name) !== undefined;
const num = (v) => Number(v ?? 0);

// The value store.epochFloor() returns (acad-43's epochsApi calls this).
export function readEpochFloor(db) {
  if (!hasTable(db, "relay_meta")) return 0;
  return num(
    db.prepare("SELECT value FROM relay_meta WHERE key = 'epoch_floor'").get()
      ?.value,
  );
}

// agent_homes / channel_leases come from acad-43; absent tables are skipped.
const maxEpochPlusOne = (db, table) =>
  hasTable(db, table)
    ? num(db.prepare(`SELECT MAX(epoch) AS m FROM ${table}`).get().m) + 1
    : 0;

// One BEGIN IMMEDIATE transaction; safe to rerun (the floor and seq only move up).
export function restoreFloor(db, nowMs) {
  db.exec("BEGIN IMMEDIATE");
  try {
    db.exec(META);
    const epochFloor = Math.max(
      readEpochFloor(db),
      nowMs,
      maxEpochPlusOne(db, "agent_homes"),
      maxEpochPlusOne(db, "channel_leases"),
    );
    const old = num(
      db.prepare("SELECT seq FROM sqlite_sequence WHERE name = 'mailbox'").get()
        ?.seq,
    );
    const seqFloor = Math.max(old, nowMs);
    db.prepare("DELETE FROM sqlite_sequence WHERE name = 'mailbox'").run();
    db.prepare(
      "INSERT INTO sqlite_sequence (name, seq) VALUES ('mailbox', ?)",
    ).run(seqFloor);
    const leases = hasTable(db, "channel_leases")
      ? db.prepare("UPDATE channel_leases SET expires_at = 0").run().changes
      : 0;
    const put = db.prepare(
      "INSERT INTO relay_meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
    );
    put.run("epoch_floor", String(epochFloor));
    put.run("restored_at", new Date(nowMs).toISOString());
    db.exec("COMMIT");
    return {
      epoch_floor: epochFloor,
      seq_floor: seqFloor,
      leases_expired: leases,
    };
  } catch (e) {
    db.exec("ROLLBACK");
    throw e;
  }
}

export function restored(opts) {
  if (!opts.db)
    throw Object.assign(new Error("--db is required"), { exitCode: 2 });
  openStore(opts.db).close(); // schema and migrations first: a backup may predate them
  const db = new DatabaseSync(opts.db);
  db.exec("PRAGMA busy_timeout = 5000");
  try {
    const r = restoreFloor(db, Date.now());
    process.stdout.write(
      `${JSON.stringify({ event: "relay_restored", ...r })}\n`,
    );
  } finally {
    db.close();
  }
}
