// Per-host mailbox: monotonic seq, after_seq pull, cumulative ack, purge, wake log.
import { aadOf, seal } from "./seal.mjs";

export function mailboxApi({ db, iso, key }) {
  const get = (sql, ...a) => db.prepare(sql).get(...a);
  const all = (sql, ...a) => db.prepare(sql).all(...a);
  const run = (sql, ...a) => db.prepare(sql).run(...a);

  const head = (host) =>
    get(
      `SELECT MAX(COALESCE((SELECT MAX(seq) FROM mailbox WHERE to_host = h.host_id), 0), h.acked_seq) AS head
       FROM hosts h WHERE h.host_id = ?`,
      host,
    )?.head ?? 0;

  function push({ toHost, fromHost, globalId, wake, env }) {
    const r = run(
      `INSERT INTO mailbox (to_host, from_host, global_id, wake, env, created_at)
       VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (to_host, global_id) DO NOTHING`,
      toHost,
      fromHost,
      globalId,
      wake ? 1 : 0,
      seal(key, aadOf(globalId), JSON.stringify(env)),
      iso(),
    );
    const row = get(
      "SELECT seq FROM mailbox WHERE to_host = ? AND global_id = ?",
      toHost,
      globalId,
    );
    return { seq: row.seq, inserted: r.changes === 1 };
  }

  const hasMail = (host, globalId) =>
    get(
      "SELECT 1 AS x FROM mailbox WHERE to_host = ? AND global_id = ?",
      host,
      globalId,
    ) !== undefined;

  function ack(host, through) {
    const upto = Math.min(through, head(host));
    run(
      "UPDATE mailbox SET acked_at = ?, env = NULL WHERE to_host = ? AND seq <= ? AND acked_at IS NULL",
      iso(),
      host,
      upto,
    );
    run(
      "UPDATE hosts SET acked_seq = MAX(acked_seq, ?) WHERE host_id = ?",
      upto,
      host,
    );
    return get("SELECT acked_seq FROM hosts WHERE host_id = ?", host).acked_seq;
  }

  return { head, push, ack, hasMail };
}
