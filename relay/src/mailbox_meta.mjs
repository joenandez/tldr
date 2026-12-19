// Mailbox bookkeeping: pending summary, purge, held-message listing, wake log.
const ACKED_TTL_MS = 24 * 3600_000;

export function mailboxMetaApi({ db, iso, clock }) {
  const all = (sql, ...a) => db.prepare(sql).all(...a);
  const get = (sql, ...a) => db.prepare(sql).get(...a);
  const run = (sql, ...a) => db.prepare(sql).run(...a);

  const pending = (host) =>
    get(
      "SELECT COUNT(*) AS count, COALESCE(SUM(wake), 0) AS wake, MIN(created_at) AS oldest_at FROM mailbox WHERE to_host = ? AND acked_at IS NULL",
      host,
    );

  function purge() {
    const cutoff = new Date(clock.now() - ACKED_TTL_MS).toISOString();
    run("DELETE FROM wake_log WHERE called_at < ?", cutoff);
    return run(
      "DELETE FROM mailbox WHERE acked_at IS NOT NULL AND acked_at < ? AND quarantined_at IS NULL",
      cutoff,
    ).changes;
  }

  return {
    pending,
    purge,
    quarantinedCount: (host) =>
      get(
        "SELECT COUNT(*) AS n FROM mailbox WHERE to_host = ? AND quarantined_at IS NOT NULL",
        host,
      ).n,
    // Unacked messages (not receipts) held for a host, for held receipts.
    unackedMessages: (host) =>
      all(
        "SELECT from_host, global_id FROM mailbox WHERE to_host = ? AND acked_at IS NULL AND instr(global_id, '/msg_') > 0 ORDER BY seq",
        host,
      ),
    logWake: (host, result) =>
      run(
        "INSERT INTO wake_log (host_id, called_at, result) VALUES (?, ?, ?)",
        host,
        iso(),
        result,
      ),
    wakeCallsSince: (host, sinceMs) =>
      all(
        "SELECT called_at FROM wake_log WHERE host_id = ? AND called_at >= ? ORDER BY called_at",
        host,
        new Date(sinceMs).toISOString(),
      ).map((r) => Date.parse(r.called_at)),
  };
}
