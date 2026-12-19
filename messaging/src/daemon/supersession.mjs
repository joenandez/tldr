// Work supersession (acad-48 T3): an operator names the open work that replaces closed work
// (`agent supersede`). The link is a row of its own, never a change to either root: the old root stays
// cancelled (or fulfilled), custody moves nowhere, and the old requester only gains a way to follow up
// on the new thread. One successor per old root (the primary key), recorded with who linked it and when.
// Schema 33.

export const SUPERSEDE_HOP_CAP = 10;

/** Schema 33: `work_supersessions`. Additive; no existing row changes. */
export function applySupersessionMigration(db) {
  db.exec(`
    CREATE TABLE work_supersessions (
      old_root_id TEXT PRIMARY KEY REFERENCES obligations(id),
      new_root_id TEXT NOT NULL REFERENCES obligations(id),
      app_id TEXT NOT NULL REFERENCES applications(id),
      source TEXT NOT NULL,
      operator TEXT NOT NULL,
      requester_principal_id TEXT NOT NULL REFERENCES principals(id),
      requester_endpoint_id TEXT,
      created_at TEXT NOT NULL,
      CHECK (old_root_id <> new_root_id)
    );
    CREATE INDEX work_supersessions_new_root ON work_supersessions(new_root_id)`);
}

// Every link that leads, through any number of hops, into the roots `startSql` selects.
const CHAIN_INTO = (
  startSql,
) => `WITH RECURSIVE chain(old_root_id, requester_principal_id, requester_endpoint_id) AS (
  SELECT s.old_root_id, s.requester_principal_id, s.requester_endpoint_id FROM work_supersessions s WHERE s.new_root_id IN (${startSql})
  UNION
  SELECT s.old_root_id, s.requester_principal_id, s.requester_endpoint_id FROM work_supersessions s JOIN chain c ON s.new_root_id = c.old_root_id
) SELECT requester_principal_id AS principal_id, requester_endpoint_id AS endpoint_id FROM chain`;

/** Who asked for the work that was superseded, directly or through earlier hops, into root `rootId`. */
export function supersededRequesters(db, rootId) {
  return db.prepare(CHAIN_INTO("SELECT ?")).all(rootId);
}

/**
 * The requester sessions of closed work superseded into `conversationId`'s work: they asked for work
 * that now lives here, so their follow-ups are admitted on this thread (thread_owner_refusal.mjs).
 */
export function supersededRequesterEndpoints(db, conversationId) {
  return db
    .prepare(
      CHAIN_INTO(
        "SELECT id FROM obligations WHERE conversation_id = ? AND role = 'root'",
      ),
    )
    .all(conversationId)
    .map((row) => row.endpoint_id)
    .filter(Boolean);
}

/** The link that replaced `rootId`, or undefined. */
export function supersessionOf(db, rootId) {
  return db
    .prepare("SELECT * FROM work_supersessions WHERE old_root_id = ?")
    .get(rootId);
}

/** Whether following successor links from `fromRootId` reaches `targetRootId` (or is it). Cycle-safe. */
export function reaches(db, fromRootId, targetRootId) {
  const seen = new Set();
  for (
    let id = fromRootId;
    id && !seen.has(id);
    id = supersessionOf(db, id)?.new_root_id
  ) {
    if (id === targetRootId) return true;
    seen.add(id);
  }
  return false;
}

/**
 * The first open root at the end of `rootId`'s successor chain in this application, or null: no link,
 * an end that is closed, a cycle, or more than SUPERSEDE_HOP_CAP hops.
 */
export function openSuccessorRoot(db, appId, rootId) {
  const seen = new Set([rootId]);
  let id = rootId;
  for (let hop = 0; hop < SUPERSEDE_HOP_CAP; hop += 1) {
    const link = supersessionOf(db, id);
    if (!link || link.app_id !== appId || seen.has(link.new_root_id))
      return null;
    const root = db
      .prepare("SELECT * FROM obligations WHERE id = ?")
      .get(link.new_root_id);
    if (root?.status === "open") return root;
    seen.add(link.new_root_id);
    id = link.new_root_id;
  }
  return null;
}
