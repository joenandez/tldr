// Agent homes (acad-43): agent_id -> home host. The first claim of an (id, uid) pins it; a claim by the
// same host+uid is idempotent; every other claim is "elsewhere". The epoch is an integer per agent: 1 at the
// first pin, +1 whenever the home changes (a re-claim after release; acad-46 moves and reassign). Connectors only claim, and release their own; moves and reassign
// (acad-46) extend this table, which is why state is free text.
export function homesApi({ db, iso, tx, nextEpoch }) {
  const get = (sql, ...a) => db.prepare(sql).get(...a);
  const all = (sql, ...a) => db.prepare(sql).all(...a);
  const run = (sql, ...a) => db.prepare(sql).run(...a);

  function claimOne(host, { id, uid }) {
    let row = get("SELECT * FROM agent_homes WHERE agent_id = ?", id);
    const inserted = !row || row.state === "released";
    if (inserted) {
      row = { uid, home_host: host, epoch: nextEpoch(row?.epoch) };
      run(
        "INSERT INTO agent_homes (agent_id, uid, home_host, epoch, state, updated_at) VALUES (?, ?, ?, ?, 'active', ?) " +
          "ON CONFLICT (agent_id) DO UPDATE SET uid = excluded.uid, home_host = excluded.home_host, epoch = excluded.epoch, state = 'active', updated_at = excluded.updated_at",
        id,
        uid,
        host,
        row.epoch,
        iso(),
      );
    }
    return {
      id,
      uid,
      mine: row.home_host === host && row.uid === uid,
      epoch: row.epoch,
      inserted,
      home_host: row.home_host,
    };
  }

  // Answers every agent in the order given; one transaction, so a frame is all-or-nothing.
  const claimHomes = (host, agents) =>
    tx(() => agents.map((a) => claimOne(host, a)));

  // Only the current home (host, uid and epoch) frees an id; the row stays, state 'released'.
  const releaseHome = (host, { id, uid, epoch }) =>
    tx(() => {
      const row = get("SELECT * FROM agent_homes WHERE agent_id = ?", id);
      const own =
        row?.state === "active" &&
        row.home_host === host &&
        row.uid === uid &&
        row.epoch === epoch;
      if (own)
        run(
          "UPDATE agent_homes SET state = 'released', updated_at = ? WHERE agent_id = ?",
          iso(),
          id,
        );
      return { released: own, epoch: row?.epoch ?? 0 };
    });

  return {
    claimHomes,
    releaseHome,
    listHomes: () =>
      all(
        "SELECT h.*, o.label AS home_label FROM agent_homes h LEFT JOIN hosts o ON o.host_id = h.home_host ORDER BY h.agent_id",
      ),
  };
}
