// Split out of migration_records.mjs (grandfathered, ratchet-only) so a new table's decision lands here.

// The tables a state movement deliberately leaves behind, each with the
// reason it stays: the OTHER half of the export allowlist. A table in neither
// this set nor TABLE_ORDER is an omission nobody decided, and
// findExportAllowlistDrift() (migration_records.mjs) refuses to let it pass as one. Listing a
// new table here is a recorded decision with a name; forgetting it is not.
export const NON_EXPORTED_TABLES = Object.freeze({
  claims:
    "bounded dispatch/resume leases held by one specific live client process; a lease has no meaning once replayed into a different daemon, and re-claiming is exactly what a resumed consumer does anyway",
  schema_migrations:
    "this daemon's own forward-migration bookkeeping for THIS state root, not migrated application content; the target root records its own",
  endpoint_host_bindings:
    "append-only host.message.lookup visibility history, rebuilt from endpoints.host_name by its triggers and the start-up backfill (src/daemon/performance_indexes.mjs); a moved state root keeps only each endpoint's current host",
  thread_owner_dirty:
    "in-transaction marker of conversations whose owners await settling (ops/thread_owners.mjs); always empty outside a transaction",
  import_manifests:
    "the target root's own import provenance and idempotency ledger; carrying a source root's manifests would make the target claim imports it never applied",
  holder_stall_watermark:
    "this root's stalled-holder catch-all install line (ac-4p2j0), not application content",
  conversation_events:
    "live runtime event stream (turn events, message deltas), compacted when the final message lands (conversation.events.v1); transient by design, not application content",
  conversation_event_heads:
    "each conversation's event seq counter (never reused); meaningless without conversation_events, which stays behind",
});
