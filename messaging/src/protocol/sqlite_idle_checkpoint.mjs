// Idle WAL checkpoint for a long-lived node:sqlite database in WAL mode (acad-104).
//
// Why: a host that snapshots only files whose size or mtime changed (Boat cloud stop) can restore a
// stale `-shm` (SQLite writes it through mmap, so its mtime may not move), and the next open reports
// "database disk image is malformed". Nothing gets a signal at stop, so the database makes itself safe
// whenever it goes quiet: once it has had no writes for IDLE_CHECKPOINT_MS, run
// `PRAGMA wal_checkpoint(TRUNCATE)`. The main file then holds every committed transaction (its mtime
// moves) and the WAL is empty, so a stale `-shm` has nothing to disagree with. Host-agnostic.
//
// How: one unref'd interval timer per database. A tick is one stat of `<db>-wal`; it checkpoints only
// when that file is non-empty and its mtime is older than the idle window. Writers pay nothing, and
// an emptied WAL means no further checkpoint until the next write. The tick runs with busy_timeout 0
// (restored after), so a reader blocking the checkpoint costs one failed attempt, never a stalled
// event loop; a busy or failed attempt retries on the next tick and logs once per streak.
//
// Use: `const stop = startIdleCheckpoint(db, dbPath, { log })` right after opening. `log(level, fields)`
// receives {event, params, result, status, latency_ms}; adapt it to the site's own logger. stop() is
// idempotent, and closing the handle with db.close() stops the timer too, so no close path can leave
// a tick that touches a closed handle.
import { statSync } from "node:fs";
import { basename } from "node:path";

export const IDLE_CHECKPOINT_MS = 10_000; // long enough to ride out a burst of writes, short enough to beat a stop
export const IDLE_CHECKPOINT_TICK_MS = 5_000; // a checkpoint lands within idle + tick of the last write

const SQLITE_BUSY = 5;
const SQLITE_LOCKED = 6;
const FAILED = "wal_idle_checkpoint_failed";
const BUSY = "wal_idle_checkpoint_busy";

// Bytes in the WAL when it is non-empty and untouched for idleMs, else 0. Throws on a stat failure other than "no WAL yet".
function idleWalBytes(walPath, idleMs) {
  try {
    const wal = statSync(walPath);
    return Date.now() - wal.mtimeMs >= idleMs ? wal.size : 0;
  } catch (err) {
    if (err.code === "ENOENT") return 0;
    throw err;
  }
}

// The checkpoint runs with busy_timeout 0 (the caller's value is restored): a blocking reader costs one failed attempt, not a stalled loop.
function truncateCheckpoint(db) {
  const before = db.prepare("PRAGMA busy_timeout").get().timeout;
  try {
    db.exec("PRAGMA busy_timeout = 0");
    return db.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get();
  } finally {
    if (db.isOpen) db.exec(`PRAGMA busy_timeout = ${before}`);
  }
}

const failure = (walBytes, err) =>
  err.errcode === SQLITE_BUSY || err.errcode === SQLITE_LOCKED
    ? { level: "warn", event: BUSY, walBytes, result: { error: err.message } }
    : {
        level: "error",
        event: FAILED,
        walBytes,
        result: { error: err.message },
        stack: err.stack,
      };

// One attempt: null when there is nothing to do, else the outcome to log.
function attempt(db, walPath, idleMs) {
  let walBytes = 0;
  try {
    walBytes = idleWalBytes(walPath, idleMs);
    if (!walBytes) return null;
    const { busy, log, checkpointed } = truncateCheckpoint(db);
    const result = { busy, log, checkpointed };
    return busy
      ? { level: "warn", event: BUSY, walBytes, result }
      : {
          level: "info",
          event: "wal_idle_checkpoint",
          walBytes,
          result,
          ok: true,
        };
  } catch (err) {
    return failure(walBytes || null, err);
  }
}

export function startIdleCheckpoint(db, dbPath, options = {}) {
  const {
    log,
    idleMs = IDLE_CHECKPOINT_MS,
    tickMs = IDLE_CHECKPOINT_TICK_MS,
  } = options;
  if (typeof log !== "function")
    throw new TypeError("startIdleCheckpoint requires a log callback");
  const walPath = `${dbPath}-wal`;
  const name = basename(dbPath);
  let stopped = false;
  let failing = false; // a failure streak logs its first line only

  const tick = () => {
    const started = Date.now();
    const out = stopped || !db.isOpen ? null : attempt(db, walPath, idleMs);
    if (out && !(failing && !out.ok)) {
      failing = !out.ok;
      const fields = {
        event: out.event,
        params: { db: name, wal_bytes: out.walBytes },
        result: out.result,
        status: out.ok ? "ok" : out.level,
        latency_ms: Date.now() - started,
      };
      log(out.level, out.stack ? { ...fields, stack: out.stack } : fields);
    }
  };

  const timer = setInterval(tick, tickMs);
  timer.unref();
  const close = db.close.bind(db);
  const stop = () => {
    stopped = true;
    clearInterval(timer);
  };
  db.close = () => {
    stop();
    return close();
  };
  return stop;
}
