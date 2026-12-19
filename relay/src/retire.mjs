// acad-110: the one writer that retires a host identity (revoke, or replaced by a re-enroll). A retired
// host gets no new mail (frames refuse unknown_host) and no wakes (the waker skips revoked hosts); here its
// queued mail fails back to each sender as a `rejected` receipt, its rows are acked, and its wake state is
// cleared, all in the caller's transaction. Retiring twice changes nothing.
import { receiptId } from "../../messaging/src/protocol/relay_wire.mjs";

export function retireApi({ db, iso, tx, push, ack, head, unackedMessages }) {
  const run = (sql, ...a) => db.prepare(sql).run(...a);
  const get = (sql, ...a) => db.prepare(sql).get(...a);

  // Returns the sender hosts that got a receipt (the server nudges the online ones).
  function retireIn(hostId, { code, by = null }) {
    const h = get("SELECT revoked_at FROM hosts WHERE host_id = ?", hostId);
    if (!h || h.revoked_at) return [];
    run(
      `UPDATE hosts SET revoked_at = ?, revoked_reason = ?, wake_state = 'idle', wake_attempts = 0,
         wake_next_at = NULL, wake_reason = NULL WHERE host_id = ?`,
      iso(),
      by ? `replaced:${by}` : "revoked",
      hostId,
    );
    const senders = new Set();
    for (const m of unackedMessages(hostId)) {
      push({
        toHost: m.from_host,
        fromHost: hostId,
        globalId: receiptId(hostId, m.global_id),
        wake: false,
        env: {
          v: 1,
          id: receiptId(hostId, m.global_id),
          from: { host: hostId },
          to: { host: m.from_host },
          receipt: { of: m.global_id, status: "rejected", code },
        },
      });
      senders.add(m.from_host);
    }
    ack(hostId, head(hostId));
    return [...senders];
  }

  return {
    retireIn,
    retire: (hostId, opts) => tx(() => retireIn(hostId, opts)),
  };
}
