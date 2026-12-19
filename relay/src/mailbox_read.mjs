// Mailbox reads that open sealed bodies: pull (throws on a body that will not decrypt), pullSettled (sets
// such rows apart for the caller to quarantine), quarantine, and the serve-time key check.
import { aadOf, unseal } from "./seal.mjs";

const PAGE_SQL =
  "SELECT seq, from_host, global_id, env FROM mailbox WHERE to_host = ? AND seq > ? AND acked_at IS NULL ORDER BY seq LIMIT ?";

export function mailboxReadApi({ db, iso, key }) {
  const open = (r) => JSON.parse(unseal(key, aadOf(r.global_id), r.env));
  const page = (host, afterSeq, limit) =>
    db.prepare(PAGE_SQL).all(host, afterSeq, limit);

  // { mails: [{seq, env}], bad: [{seq, from_host, global_id, error}] }; bad rows are skipped, in order.
  function pullSettled(host, afterSeq, limit) {
    const mails = [];
    const bad = [];
    for (const r of page(host, afterSeq, limit)) {
      try {
        mails.push({ seq: r.seq, env: open(r) });
      } catch (error) {
        bad.push({ ...r, env: undefined, error });
      }
    }
    return { mails, bad };
  }

  // Sets a row aside: out of every live query (acked), ciphertext kept, never purged. 1 if it was live.
  const quarantine = (host, seq) =>
    db
      .prepare(
        "UPDATE mailbox SET acked_at = ?1, quarantined_at = ?1 WHERE to_host = ?2 AND seq = ?3 AND acked_at IS NULL",
      )
      .run(iso(), host, seq).changes;

  // false when the newest live sealed body does not open with this key (a wrong --key-file); null when none.
  function keyMatches() {
    const r = db
      .prepare(
        "SELECT global_id, env FROM mailbox WHERE env LIKE 'v1:%' AND quarantined_at IS NULL ORDER BY seq DESC LIMIT 1",
      )
      .get();
    let ok = null;
    if (r)
      try {
        open(r);
        ok = true;
      } catch {
        ok = false;
      }
    return ok;
  }

  return {
    pull: (host, afterSeq, limit) =>
      page(host, afterSeq, limit).map((r) => ({ seq: r.seq, env: open(r) })),
    pullSettled,
    quarantine,
    keyMatches,
  };
}
