import { withTransaction } from "./db.mjs";

const CLOSE_COPY =
  "CREATE INDEX deliveries_close_copy ON deliveries(source_obligation_id) WHERE route_reason = 'close.delivery_confirmed' AND created_at >= ''";

// never-wait busy-line sweep (busy_line.mjs): range reads past its low-water mark and joins
// deliveries by message, so no full scans. Performance only, so deliberately not a schema
// version: a rolled-back schema-30 daemon must still open this database.
// Returns `version` so openSchema can return the migrated schema version through it.
export function ensurePerformanceIndexes(db, version) {
  // Earlier builds made deliveries_close_copy with created_at > '', which drops a row whose created_at
  // is ''. Replace a definition that differs (sqlite_master keeps the text without IF NOT EXISTS). Check, drop and
  // create hold one write lock, as in ensureHolderStallIndexes: with the create outside it, an older build opening
  // the same file between the two remade its own definition and this one kept it. Same name, so the plan tests and
  // older daemons see one index.
  withTransaction(db, () => {
    const stored = db
      .prepare(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'deliveries_close_copy'",
      )
      .get()?.sql;
    if (stored === CLOSE_COPY) return;
    if (stored !== undefined) db.exec("DROP INDEX deliveries_close_copy");
    db.exec(CLOSE_COPY);
  });
  db.exec(`
    CREATE INDEX IF NOT EXISTS messages_routed_inbound_created ON messages(created_at, id) WHERE origin = 'inbound' AND origin_channel_route_id IS NOT NULL;
    CREATE INDEX IF NOT EXISTS messages_agent_created ON messages(created_at) WHERE origin = 'agent';
    CREATE INDEX IF NOT EXISTS messages_conversation_origin ON messages(conversation_id, origin, created_at);
    CREATE INDEX IF NOT EXISTS deliveries_message ON deliveries(message_id);
    CREATE INDEX IF NOT EXISTS deliveries_unread_created ON deliveries(created_at, message_id) WHERE read_at IS NULL AND state != 'failed' AND created_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS resume_requests_message ON resume_requests(message_id);
    CREATE INDEX IF NOT EXISTS obligations_parent ON obligations(parent_id);
    CREATE INDEX IF NOT EXISTS obligations_custodian ON obligations(custodian_endpoint_id);
    CREATE INDEX IF NOT EXISTS resume_requests_conversation ON resume_requests(conversation_id);
    CREATE INDEX IF NOT EXISTS resume_requests_replacement ON resume_requests(replacement_endpoint_id);
    CREATE INDEX IF NOT EXISTS reply_bindings_conversation ON reply_bindings(conversation_id);
    CREATE INDEX IF NOT EXISTS message_effects_handoff_offer ON message_effects(effect) WHERE effect = 'handoff.offer';
    -- A delivery's latest claim (delivery.claim's offer order) is a seek, not a scan of claim history.
    -- resource_id leads: with resource_type first, the planner (no statistics) took this
    -- whole-history index for every "resource_type = ? AND state = 'claimed'" read over the
    -- claimed-only partial index, and the resumer's 1 s tick walked every claim of the type.
    DROP INDEX IF EXISTS claims_resource_latest;
    CREATE INDEX IF NOT EXISTS claims_resource_id_latest ON claims(resource_id, resource_type, id);
    -- The channel-copy sweep and route retire (channel_copy_sweep.mjs) read only unfinished channel copies.
    CREATE INDEX IF NOT EXISTS deliveries_channel_open ON deliveries(created_at) WHERE channel_route_id IS NOT NULL AND state IN ('pending', 'claimed') AND read_at IS NULL;
    -- A route's newest settled copy (channel_consumer_liveness.mjs): has the sweep proved it has no consumer?
    CREATE INDEX IF NOT EXISTS deliveries_channel_settled ON deliveries(channel_route_id, updated_at) WHERE channel_route_id IS NOT NULL AND (state = 'delivered' OR failure_cause = 'channel_consumer_absent');
    -- Owner-process reconciliation, every listener pass: each WHERE repeats its query's own terms
    -- (WATCHED_ENDPOINTS, BUSY_OVER_EXITED_OWNER, REVIVED_IDLE_ENDPOINTS) so the pass reads a few
    -- rows instead of every endpoint.
    CREATE INDEX IF NOT EXISTS endpoints_owner_unexited ON endpoints(state) WHERE owner_process_pid IS NOT NULL AND owner_process_exited_at IS NULL;
    CREATE INDEX IF NOT EXISTS endpoints_owner_exited_busy ON endpoints(state) WHERE state = 'busy' AND owner_process_pid IS NOT NULL AND owner_process_exited_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS endpoints_owner_exited_revivable ON endpoints(state) WHERE state = 'idle' AND launch_mode IS NOT 'non_interactive' AND owner_process_pid IS NOT NULL AND owner_process_exited_at IS NOT NULL;
    -- The false-exit clear looks up recorded exits by the pids a snapshot shows alive (owner_absence.mjs).
    CREATE INDEX IF NOT EXISTS endpoints_owner_exited_pid ON endpoints(owner_process_pid) WHERE owner_process_exited_at IS NOT NULL;
    -- The idle gate reads only recent recorded exits (owner_absence.mjs ANY_EXITED_OWNER): a range seek, not a scan of every recorded exit.
    CREATE INDEX IF NOT EXISTS endpoints_owner_exited_at ON endpoints(owner_process_exited_at) WHERE owner_process_exited_at IS NOT NULL;
    -- lifecycle.view and delivery.claim on the live database: each read scanned a whole table on the
    -- daemon's main thread. A database with no planner statistics plans from the SQL and the indexes alone, and an
    -- older daemon after a rollback runs its own SQL against these, so each index is opt-in: SQLite uses a partial
    -- index only for a query whose WHERE implies every term of the index's WHERE, so its terms admit only the
    -- statements it is for, and each of those reads a subset of the rows its old plan read, for any data.
    -- test/unit/index_plan_differential.test.mjs holds the statements each one serves; add an index only with that diff.
    -- Round-2 builds of this step made these three; a database that ran one still holds them.
    DROP INDEX IF EXISTS endpoints_principal;
    DROP INDEX IF EXISTS deliveries_source_obligation;
    DROP INDEX IF EXISTS deliveries_open_endpoint_route_created;
    -- One root's acknowledgements in flight (lifecycle.view ack_in_flight, and an acknowledging update's guard): only active
    -- acks, so any statement that can use it reads a subset of the active rows it scanned before. No opt-in term.
    CREATE INDEX IF NOT EXISTS deliveries_ack_in_flight ON deliveries(source_obligation_id) WHERE route_reason = 'ack.provider_confirmed' AND state IN ('pending', 'claimed');
    -- One root's staged close copies (rootResolution's staged CTE). created_at >= '' holds for every non-NULL text,
    -- '' included (TEXT NOT NULL admits it and state import does not check it), and is the opt-in: only a query
    -- that states it verbatim can use the index, so the readers that start from the root's close effects and fetch
    -- copies by message (hasActiveStagedResolution, activeStagedResolution, the latest-resolution read,
    -- stagedResolutionFacts, here and in older daemons) keep that plan. created_at IS NOT NULL would not do: SQLite
    -- drops that term from a query, created_at being NOT NULL. Created above, under the write lock (CLOSE_COPY).
    -- One root's scheduled wakes after a time (lifecycle.view operator wake count). A query's created_at > ? implies
    -- created_at IS NOT NULL, so only a ranged read of the literal 'scheduled.wake' opts in; the dead-holder lookup
    -- (endpoint, root, no time) keeps its endpoint seek.
    CREATE INDEX IF NOT EXISTS deliveries_scheduled_wake ON deliveries(source_obligation_id, created_at) WHERE route_reason = 'scheduled.wake' AND created_at IS NOT NULL;
    -- One endpoint's open copies oldest first (delivery.claim by endpoint, with or without channel_route_id): only
    -- active rows, in claim order, so no temp b-tree. Every user names one endpoint and the active states, and before
    -- it read that endpoint's rows (deliveries_endpoint_unread) or every active row; live has one route per endpoint,
    -- so the consumer's poll reads the same rows as it would on (endpoint, route). No opt-in term.
    CREATE INDEX IF NOT EXISTS deliveries_open_endpoint_created ON deliveries(endpoint_id, created_at, id) WHERE state IN ('pending', 'claimed');
    -- The resumer's 1 s tick. Each index's WHERE is a term its statements state verbatim and no
    -- other statement needs, so only they opt in; each reads a subset of the rows the old plan read, for any data.
    -- The pending queue in claim order (the resumer's candidates read, which adds the term; before, a
    -- scan of every resume request). created_at >= '' is the opt-in and holds for every row (TEXT NOT NULL, '' included):
    -- a read of one message's or endpoint's pending requests states state = 'pending' without it and keeps its seek,
    -- where a bare state = 'pending' index would make it read the whole queue. The key leads with the constant state
    -- so it plans as a seek and the ORDER BY needs no sort.
    CREATE INDEX IF NOT EXISTS resume_requests_pending ON resume_requests(state, created_at, id) WHERE state = 'pending' AND created_at >= '';
    -- Failed requests with no replacement, by the typed reason (the replacement-recovery read; before, every request with
    -- no replacement). Both key columns are the read's own equalities, so it reads a subset of the rows it did.
    CREATE INDEX IF NOT EXISTS resume_requests_failed_reason ON resume_requests(replacement_failure_reason, replacement_endpoint_id) WHERE state = 'failed';
    -- Endpoints with a live launch-token owner (run_input liveRunCandidates; before, every endpoint).
    CREATE INDEX IF NOT EXISTS endpoints_live_owned ON endpoints(state) WHERE owner_launch_token IS NOT NULL AND owner_process_exited_at IS NULL;
    -- Endpoints holding unread mail, then each one's unread copies by age (the resumer's successor read, a loose index scan:
    -- min(endpoint_id) seeks one endpoint per step, and a surviving endpoint's window is a range seek). created_at >= '' is
    -- the opt-in and holds for every row (TEXT NOT NULL, '' included): the read states it verbatim, and the other unread
    -- readers (deliveries_unread_created's, the by-endpoint ones) do not, so they keep their plans. Only unread rows, so
    -- for any data a plan that can use it reads a subset of the unread rows the old stage read.
    CREATE INDEX IF NOT EXISTS deliveries_unread_endpoint_created ON deliveries(endpoint_id, created_at) WHERE read_at IS NULL AND state != 'failed' AND created_at >= '';
    -- Deliveries whose takeover was decided (availabilityTakeoverReplay; before, every delivery of the endpoint).
    CREATE INDEX IF NOT EXISTS deliveries_takeover_decided ON deliveries(endpoint_id, message_id) WHERE takeover_decided_at IS NOT NULL`);
  ensureSenderEndpointIndex(db);
  ensureHostBindings(db);
  return version;
}

// thread.list, lifecycle.view and routing read obligation chains by parent, resume requests
// by conversation and lineage, reply bindings by conversation, and effects by their declared
// sender, once per listed thread; without these each read full-scanned its table.
// json_extract raises on malformed JSON, so an index on it would refuse every later write of
// such a row and fail startup on one already stored. The one writer stores JSON.stringify
// output, so it is built only when every stored payload parses; a database holding a bad row
// keeps the scan it has today rather than failing to open.
function ensureSenderEndpointIndex(db) {
  if (
    db
      .prepare(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'message_effects_sender_endpoint'",
      )
      .get()
  )
    return;
  if (
    db
      .prepare(
        "SELECT 1 FROM message_effects WHERE NOT json_valid(effect_payload) LIMIT 1",
      )
      .get()
  )
    return;
  db.exec(
    "CREATE INDEX message_effects_sender_endpoint ON message_effects(json_extract(effect_payload, '$.declaration.sender_endpoint_id'))",
  );
}

// Append-only history of every host an endpoint was ever bound to; host.message.lookup
// authorizes through it because a headless resume clears endpoints.host_name (wake routing
// needs that). Deliberately not a schema version, for the same rollback reason as above.
// Triggers record every write of a non-NULL host_name, and the backfill re-seeds from the
// current binding on every start (idempotent), so no registration site can miss one.
function ensureHostBindings(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS endpoint_host_bindings (
      endpoint_id TEXT NOT NULL REFERENCES endpoints(id),
      host_name TEXT NOT NULL,
      first_bound_at TEXT NOT NULL,
      PRIMARY KEY (endpoint_id, host_name)
    );
    CREATE INDEX IF NOT EXISTS endpoint_host_bindings_host ON endpoint_host_bindings(host_name);
    CREATE TRIGGER IF NOT EXISTS endpoint_host_bindings_insert AFTER INSERT ON endpoints WHEN NEW.host_name IS NOT NULL
    BEGIN
      INSERT OR IGNORE INTO endpoint_host_bindings (endpoint_id, host_name, first_bound_at)
        VALUES (NEW.id, NEW.host_name, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
    END;
    CREATE TRIGGER IF NOT EXISTS endpoint_host_bindings_update AFTER UPDATE OF host_name ON endpoints WHEN NEW.host_name IS NOT NULL
    BEGIN
      INSERT OR IGNORE INTO endpoint_host_bindings (endpoint_id, host_name, first_bound_at)
        VALUES (NEW.id, NEW.host_name, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
    END;
    INSERT OR IGNORE INTO endpoint_host_bindings (endpoint_id, host_name, first_bound_at)
      SELECT id, host_name, updated_at FROM endpoints WHERE host_name IS NOT NULL`);
}

// claims.limit_refused_at: when a usage limit refused this claim's launch
// NULL: never refused by one. Additive and nullable, so like the
// indexes above it is deliberately not a schema version: a rolled-back
// schema-30 daemon still opens the database and ignores the column. It lives
// on claims, which a state export leaves behind (NON_EXPORTED_TABLES), so the
// export format does not change; an imported wake starts a fresh window.
export function ensureLimitRefusedColumn(db, version) {
  if (
    !db
      .prepare("PRAGMA table_info(claims)")
      .all()
      .some((c) => c.name === "limit_refused_at")
  )
    db.exec("ALTER TABLE claims ADD COLUMN limit_refused_at TEXT");
  // Only limit-refused claims: the first-refusal lookup never scans claims.
  db.exec(
    "CREATE INDEX IF NOT EXISTS claims_limit_refused ON claims(resource_id, limit_refused_at) WHERE limit_refused_at IS NOT NULL",
  );
  return version;
}

// Catch-all (holder_stall.mjs): its sweeps seek open work by age and
// attempts by root, never scanning obligation history. The watermark row is
// written once, by the first daemon that opens this database with the
// catch-all: work that went quiet before it is install backlog and is never
// noticed one by one. Additive, so not a schema version either. The parent index has its own
// name: ensurePerformanceIndexes' obligations_parent(parent_id) is a different index.
export function ensureHolderStallIndexes(db, version) {
  // Pre-#91 branch builds named our index obligations_parent; give the name back to #91's.
  // Check and repair hold one write lock, so a second opener cannot run between them.
  withTransaction(db, () => {
    const legacy =
      db
        .prepare(
          "SELECT count(*) AS n FROM pragma_index_info('obligations_parent')",
        )
        .get().n > 1;
    if (legacy)
      db.exec(
        "DROP INDEX obligations_parent; CREATE INDEX obligations_parent ON obligations(parent_id)",
      );
  });
  db.exec(`
    CREATE INDEX IF NOT EXISTS obligations_parent_role_generation ON obligations(parent_id, role, generation);
    CREATE INDEX IF NOT EXISTS obligations_open_leaf_updated ON obligations(updated_at, id) WHERE status = 'open' AND role IN ('attempt', 'delegation');
    CREATE INDEX IF NOT EXISTS obligations_open_root_updated ON obligations(updated_at, id) WHERE status = 'open' AND role = 'root';
    CREATE TABLE IF NOT EXISTS holder_stall_watermark (id INTEGER PRIMARY KEY CHECK (id = 1), installed_at TEXT NOT NULL)`);
  db.prepare(
    "INSERT OR IGNORE INTO holder_stall_watermark (id, installed_at) VALUES (1, ?)",
  ).run(new Date().toISOString());
  return version;
}

// endpoints.helm_run_id / helm_job_id: the Helm run and job whose env (HELM_RUN_ID / HELM_JOB_ID) the session
// registered under. The resumer strips HELM_* from the child it launches, so these are the only
// durable evidence that a session was created by a scheduled run; the first non-null value is kept. NULL: not a
// scheduled session, or one that predates the columns. Additive and nullable, so like the columns below it is
// deliberately not a schema version: a rolled-back daemon still opens the database and ignores them.
export function ensureHelmRunColumns(db, version) {
  const have = new Set(
    db
      .prepare("PRAGMA table_info(endpoints)")
      .all()
      .map((c) => c.name),
  );
  for (const column of ["helm_run_id", "helm_job_id"])
    if (!have.has(column))
      db.exec(`ALTER TABLE endpoints ADD COLUMN ${column} TEXT`);
  return version;
}

// conversations.starter_owner_endpoint_id / target_owner_endpoint_id: the session that owns each
// side of a thread, written only at thread start and when the thread is passed
// (ops/thread_owners.mjs). NULL for a user side and on every thread that predates them. Additive and
// nullable, so like the indexes above it is deliberately not a schema version: a rolled-back
// schema-30 daemon still opens the database and ignores the columns (its state.export drift check
// would refuse until it is upgraded again).
// Every change to a thread's obligations marks the conversation in thread_owner_dirty (only when it
// has an owner, so an unowned thread never touches it); withTransaction settles the marked
// conversations once, before COMMIT, so a cascade of closes is read as its final state.
export function ensureThreadOwners(db, version) {
  const have = new Set(
    db
      .prepare("PRAGMA table_info(conversations)")
      .all()
      .map((c) => c.name),
  );
  for (const column of [
    "starter_owner_endpoint_id",
    "target_owner_endpoint_id",
  ])
    if (!have.has(column))
      db.exec(`ALTER TABLE conversations ADD COLUMN ${column} TEXT`);
  const mark = (event) => `
    CREATE TRIGGER IF NOT EXISTS obligations_owner_dirty_${event.split(" ")[0].toLowerCase()}
    AFTER ${event} ON obligations
    WHEN (SELECT starter_owner_endpoint_id IS NOT NULL OR target_owner_endpoint_id IS NOT NULL FROM conversations WHERE id = NEW.conversation_id)
    BEGIN INSERT OR IGNORE INTO thread_owner_dirty (conversation_id) VALUES (NEW.conversation_id); END;`;
  db.exec(`
    DROP TRIGGER IF EXISTS obligations_delegation_end_returns_owner;
    CREATE TABLE IF NOT EXISTS thread_owner_dirty (conversation_id TEXT PRIMARY KEY);
    ${mark("INSERT")}${mark("UPDATE OF status, custodian_endpoint_id")}`);
  db.threadOwnersReady = true;
  return version;
}
