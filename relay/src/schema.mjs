// Relay v0 schema (design §7 + conflict_at from §15 M4). One SQLite file.
export const SCHEMA_VERSION = 1;

export const SCHEMA = `
CREATE TABLE IF NOT EXISTS hosts (
  host_id TEXT PRIMARY KEY, label TEXT NOT NULL UNIQUE, public_key TEXT NOT NULL,
  created_at TEXT NOT NULL, revoked_at TEXT, revoked_reason TEXT, last_seen_at TEXT,
  acked_seq INTEGER NOT NULL DEFAULT 0,
  wake_state TEXT NOT NULL DEFAULT 'idle' CHECK (wake_state IN ('idle','in_flight','refused')),
  wake_attempts INTEGER NOT NULL DEFAULT 0, wake_next_at TEXT, wake_reason TEXT,
  conflict_at TEXT, conflict_reason TEXT
);
CREATE TABLE IF NOT EXISTS enroll_tokens (
  token_hash TEXT PRIMARY KEY, label TEXT NOT NULL, expires_at TEXT NOT NULL, used_at TEXT, host_id TEXT,
  replaces TEXT
);
CREATE TABLE IF NOT EXISTS mailbox (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  to_host TEXT NOT NULL REFERENCES hosts(host_id),
  from_host TEXT NOT NULL, global_id TEXT NOT NULL, wake INTEGER NOT NULL,
  env TEXT, created_at TEXT NOT NULL, acked_at TEXT, quarantined_at TEXT,
  UNIQUE (to_host, global_id)
);
CREATE INDEX IF NOT EXISTS mailbox_open ON mailbox (to_host, seq) WHERE acked_at IS NULL;
CREATE TABLE IF NOT EXISTS wake_log (
  host_id TEXT NOT NULL, called_at TEXT NOT NULL, result TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS wake_log_host ON wake_log (host_id, called_at);
-- Agent homes (first claim of an (id, uid) pins it) and channel leases. epoch is an integer, monotonic per row.
-- state is free text on purpose: 'moving' and 'released' (and a later reassign) need no migration.
CREATE TABLE IF NOT EXISTS agent_homes (
  agent_id TEXT PRIMARY KEY, uid TEXT NOT NULL, home_host TEXT NOT NULL REFERENCES hosts(host_id),
  epoch INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'active', updated_at TEXT NOT NULL
);
-- Per signed-issuer subject, tokens with iat < revoked_before are void. Monotonic.
CREATE TABLE IF NOT EXISTS issuer_revocations (
  iss TEXT NOT NULL, sub TEXT NOT NULL, revoked_before TEXT NOT NULL, kind TEXT NOT NULL, jti TEXT,
  received_at TEXT NOT NULL, PRIMARY KEY (iss, sub)
);
CREATE TABLE IF NOT EXISTS channel_leases (
  channel_key TEXT PRIMARY KEY, owner_host TEXT NOT NULL REFERENCES hosts(host_id),
  epoch INTEGER NOT NULL, expires_at INTEGER NOT NULL
);
`;

// Additive: a relay database created before conflict_reason gets the column.
export function migrate(db) {
  const has = db
    .prepare("PRAGMA table_info(hosts)")
    .all()
    .some((c) => c.name === "conflict_reason");
  if (!has) db.exec("ALTER TABLE hosts ADD COLUMN conflict_reason TEXT");
  // The host a token created, so a retry after a failed durable answer finds it.
  const hasHostId = db
    .prepare("PRAGMA table_info(enroll_tokens)")
    .all()
    .some((c) => c.name === "host_id");
  if (!hasHostId) db.exec("ALTER TABLE enroll_tokens ADD COLUMN host_id TEXT");
  // A body that will not decrypt is set aside (acked, ciphertext kept) instead of blocking the mailbox.
  const hasQuarantine = db
    .prepare("PRAGMA table_info(mailbox)")
    .all()
    .some((c) => c.name === "quarantined_at");
  if (!hasQuarantine)
    db.exec("ALTER TABLE mailbox ADD COLUMN quarantined_at TEXT");
  // Why a host was retired, and the host a re-enroll token replaces.
  addColumn(db, "hosts", "revoked_reason");
  addColumn(db, "enroll_tokens", "replaces");
  // A host enrolled by a signed token is bound to its issuer subject. NULL = local host.
  // token_iat: the iat (s) of the token that created a signed host; `remove` retires by it.
  for (const c of ["issuer", "subject", "scope", "account", "token_iat"])
    addColumn(db, "hosts", c);
  db.exec(
    "CREATE UNIQUE INDEX IF NOT EXISTS hosts_subject ON hosts (issuer, subject) WHERE subject IS NOT NULL AND revoked_at IS NULL",
  );
}

function addColumn(db, table, col) {
  const cols = db.prepare(`PRAGMA table_info(${table})`).all();
  if (!cols.some((c) => c.name === col))
    db.exec(`ALTER TABLE ${table} ADD COLUMN ${col} TEXT`);
}
