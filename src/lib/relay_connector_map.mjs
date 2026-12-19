// The connector's own map, <state-root>/relay/connector.db (node:sqlite). Not the daemon's schema:
// it holds only what the daemon cannot (thread <-> local ids, inbound dedupe with the exact payload
// committed, outbound progress, held-status coalescing). Design §5.3 as amended by §15.
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { startIdleCheckpoint } from "../../messaging/src/protocol/sqlite_idle_checkpoint.mjs";
import { chainOf } from "./relay_connector_commit.mjs";
import { isDaemonDown } from "./relay_connector_daemon.mjs";

const SCHEMA = `
CREATE TABLE IF NOT EXISTS threads (
  thread TEXT PRIMARY KEY, conversation_id TEXT NOT NULL UNIQUE, root_id TEXT,
  proxy_principal_id TEXT NOT NULL, proxy_endpoint_id TEXT NOT NULL, local_endpoint_id TEXT,
  local_address TEXT, peer_host TEXT NOT NULL, peer_address TEXT NOT NULL, open_gid TEXT,
  role TEXT NOT NULL CHECK (role IN ('requester','holder')), updated_at TEXT);
CREATE TABLE IF NOT EXISTS inbound (
  global_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, payload TEXT,
  state TEXT NOT NULL CHECK (state IN ('committing','committed','rejected')),
  local_message_id TEXT, detail TEXT, fails INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS outbound (
  delivery_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, env_id TEXT, thread TEXT,
  state TEXT NOT NULL CHECK (state IN ('pushed','done','failing','failed')),
  detail TEXT, updated_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS outbound_env ON outbound (env_id);
CREATE INDEX IF NOT EXISTS outbound_message ON outbound (message_id);
CREATE INDEX IF NOT EXISTS inbound_local ON inbound (local_message_id);
CREATE TABLE IF NOT EXISTS held (root_id TEXT NOT NULL, code TEXT NOT NULL, PRIMARY KEY (root_id, code));
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);`;

const THREAD_COLS = [
  "thread",
  "conversation_id",
  "root_id",
  "proxy_principal_id",
  "proxy_endpoint_id",
  "local_endpoint_id",
  "local_address",
  "peer_host",
  "peer_address",
  "open_gid",
  "role",
];
const now = () => new Date().toISOString();

// log: the connector's `log(entry)`; idleCheckpoint: { idleMs, tickMs } for tests (acad-104).
export function openConnectorMap(stateRoot, { log, idleCheckpoint } = {}) {
  mkdirSync(join(stateRoot, "relay"), { recursive: true, mode: 0o700 });
  const dbPath = join(stateRoot, "relay", "connector.db");
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;");
  // Closing the map (db.close) stops the timer.
  if (log)
    startIdleCheckpoint(db, dbPath, {
      log: (level, entry) => log({ level, ...entry }),
      ...idleCheckpoint,
    });
  db.exec(SCHEMA);
  // A map written before threads had updated_at: add it, and give old rows today's date (never pruned early).
  if (
    !db
      .prepare("PRAGMA table_info(threads)")
      .all()
      .some((c) => c.name === "updated_at")
  )
    db.exec("ALTER TABLE threads ADD COLUMN updated_at TEXT");
  db.prepare("UPDATE threads SET updated_at = ? WHERE updated_at IS NULL").run(
    now(),
  );
  const get = (sql, ...args) => db.prepare(sql).get(...args) ?? null;
  const run = (sql, ...args) => db.prepare(sql).run(...args);
  const upsertThread = `INSERT INTO threads (${THREAD_COLS.join(",")},updated_at) VALUES (${THREAD_COLS.map(() => "?").join(",")},?)
    ON CONFLICT(thread) DO UPDATE SET root_id = excluded.root_id, local_endpoint_id = excluded.local_endpoint_id,
      peer_address = excluded.peer_address, open_gid = COALESCE(threads.open_gid, excluded.open_gid),
      updated_at = ?`;
  return {
    db,
    close: () => db.close(),
    thread: (thread) => get("SELECT * FROM threads WHERE thread = ?", thread),
    threadByConversation: (id) =>
      get("SELECT * FROM threads WHERE conversation_id = ?", id),
    putThread: (row) =>
      run(
        upsertThread,
        ...THREAD_COLS.map((c) => row[c] ?? null),
        now(),
        now(),
      ),
    touchThread: (thread) =>
      run("UPDATE threads SET updated_at = ? WHERE thread = ?", now(), thread),
    pinPeerAddress: (thread, address) =>
      run(
        "UPDATE threads SET peer_address = ? WHERE thread = ?",
        address,
        thread,
      ),
    inbound: (gid) => get("SELECT * FROM inbound WHERE global_id = ?", gid),
    inboundByLocal: (messageId) =>
      get("SELECT * FROM inbound WHERE local_message_id = ?", messageId),
    // The first write wins: a replay must keep the payload already committed.
    putInbound: ({ gid, seq, payload = null, state = "committing" }) =>
      run(
        "INSERT OR IGNORE INTO inbound (global_id, seq, payload, state, updated_at) VALUES (?,?,?,?,?)",
        gid,
        seq,
        payload,
        state,
        now(),
      ),
    setInbound: (gid, fields) => {
      const keys = Object.keys(fields);
      run(
        `UPDATE inbound SET ${keys.map((k) => `${k} = ?`).join(", ")}, updated_at = ? WHERE global_id = ?`,
        ...keys.map((k) => fields[k]),
        now(),
        gid,
      );
    },
    outbound: (deliveryId) =>
      get("SELECT * FROM outbound WHERE delivery_id = ?", deliveryId),
    outboundByEnv: (envId) =>
      get("SELECT * FROM outbound WHERE env_id = ?", envId),
    outboundByMessage: (messageId) =>
      get("SELECT * FROM outbound WHERE message_id = ?", messageId),
    outboundFailing: () =>
      db.prepare("SELECT * FROM outbound WHERE state = 'failing'").all(),
    putOutbound: ({
      deliveryId,
      messageId,
      envId = null,
      thread = null,
      state,
      detail = null,
    }) =>
      run(
        `INSERT INTO outbound (delivery_id, message_id, env_id, thread, state, detail, updated_at) VALUES (?,?,?,?,?,?,?)
         ON CONFLICT(delivery_id) DO UPDATE SET state = excluded.state, detail = excluded.detail,
           env_id = COALESCE(excluded.env_id, outbound.env_id), thread = COALESCE(excluded.thread, outbound.thread),
           updated_at = excluded.updated_at`,
        deliveryId,
        messageId,
        envId,
        thread,
        state,
        detail,
        now(),
      ),
    // One visible held update per (root, code): read first, mark after the commit.
    hasHeld: (rootId, code) =>
      get(
        "SELECT 1 AS x FROM held WHERE root_id = ? AND code = ?",
        rootId,
        code,
      ) !== null,
    markHeld: (rootId, code) =>
      run(
        "INSERT OR IGNORE INTO held (root_id, code) VALUES (?, ?)",
        rootId,
        code,
      ),
    staleThreads: (before) =>
      db
        .prepare(
          "SELECT thread, root_id FROM threads WHERE updated_at < ? AND root_id IS NOT NULL",
        )
        .all(before),
    delKv: (k) => run("DELETE FROM kv WHERE k = ?", k),
    // Rows that are finished and older than `before` (ISO). Inbound rows above the ack cursor stay: the relay
    // may still redeliver them. A thread stays while it or any of its outbound mail is newer than `before`.
    prune: ({ before, ackedSeq }) => {
      const gone = {
        inbound: run(
          "DELETE FROM inbound WHERE state IN ('committed','rejected') AND updated_at < ? AND seq <= ?",
          before,
          ackedSeq,
        ).changes,
        outbound: run(
          "DELETE FROM outbound WHERE state IN ('done','failed') AND updated_at < ?",
          before,
        ).changes,
      };
      gone.threads = run(
        `DELETE FROM threads WHERE updated_at < ? AND NOT EXISTS
           (SELECT 1 FROM outbound o WHERE o.thread = threads.thread)`,
        before,
      ).changes;
      run(
        "DELETE FROM held WHERE root_id NOT IN (SELECT root_id FROM threads WHERE root_id IS NOT NULL)",
      );
      gone.kv = run(
        "DELETE FROM kv WHERE k LIKE 'rejected_thread:%' AND v < ?",
        before,
      ).changes;
      return gone;
    },
    kv: (k) => get("SELECT v FROM kv WHERE k = ?", k)?.v ?? null,
    setKv: (k, v) =>
      run(
        "INSERT INTO kv (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        k,
        v,
      ),
  };
}

// A thread whose root is still open locally is the only way to map its mail: it stays however idle (else a
// late reply finds no thread and is lost). Touching it re-checks it after another retention period.
async function openRoot(ctx, thread, rootId) {
  try {
    const chain = await chainOf(ctx, rootId);
    return Boolean(chain) && chain.status !== "done";
  } catch (error) {
    if (isDaemonDown(error)) throw error;
    ctx.log({
      event: "relay_connector_prune_check_failed",
      status: "error",
      params: { thread },
      result: { code: error.code ?? "error", message: error.message },
    });
    return true; // unknown: the thread stays
  }
}

async function keepOpenRoots(ctx, before) {
  let kept = 0;
  for (const { thread, root_id: rootId } of ctx.map.staleThreads(before)) {
    // eslint-disable-next-line no-await-in-loop -- one daemon call per stale thread, a few at most per week
    if (await openRoot(ctx, thread, rootId)) {
      ctx.map.touchThread(thread);
      kept += 1;
    }
  }
  return kept;
}

// Old terminal rows leave connector.db on a slow tick (config.pruneMs), never in the middle of a page.
export async function pruneDue(ctx) {
  const { pruneMs, retentionMs } = ctx.config;
  if (Date.now() - ctx.lastPrune < pruneMs) return;
  const before = new Date(Date.now() - retentionMs).toISOString();
  // A daemon that is down ends this try (lastPrune stays, the next tick repeats it). Any other error from the
  // check is logged and keeps that thread.
  const keptOpen = await keepOpenRoots(ctx, before);
  ctx.lastPrune = Date.now();
  const result = ctx.map.prune({ before, ackedSeq: ctx.ackedSeq });
  ctx.log({
    event: "relay_connector_pruned",
    status: "ok",
    result: { ...result, kept_open_roots: keptOpen },
  });
}
