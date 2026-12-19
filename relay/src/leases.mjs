// Channel leases (acad-43): one owner host per Slack app / email inbox, self-fencing. The owner holds a
// lease for LEASE_TTL_MS and renews it; a connector stops its listener at its own valid_until. A different
// host is granted the key only once now > expires_at + STOP_MARGIN_MS, so the old owner has stopped.
export const LEASE_TTL_MS = 30_000;
export const STOP_MARGIN_MS = 15_000;

export function leasesApi({ db, clock, tx, nextEpoch }) {
  const get = (sql, ...a) => db.prepare(sql).get(...a);
  const run = (sql, ...a) => db.prepare(sql).run(...a);

  // Returns { held, epoch, ttl_ms, ...what the log needs }. Denied: ttl_ms = ms until it could be granted.
  function acquire(host, key) {
    return tx(() => {
      const now = clock.now();
      const row = get(
        "SELECT * FROM channel_leases WHERE channel_key = ?",
        key,
      );
      const ours = row?.owner_host === host;
      const free = !row || now > row.expires_at + STOP_MARGIN_MS;
      if (!ours && !free)
        return {
          held: false,
          epoch: row.epoch,
          ttl_ms: row.expires_at + STOP_MARGIN_MS - now,
          owner: row.owner_host,
        };
      const epoch = ours ? row.epoch : nextEpoch(row?.epoch);
      run(
        "INSERT INTO channel_leases (channel_key, owner_host, epoch, expires_at) VALUES (?, ?, ?, ?) " +
          "ON CONFLICT (channel_key) DO UPDATE SET owner_host = excluded.owner_host, epoch = excluded.epoch, expires_at = excluded.expires_at",
        key,
        host,
        epoch,
        now + LEASE_TTL_MS,
      );
      return {
        held: true,
        epoch,
        ttl_ms: LEASE_TTL_MS,
        taken_from: ours ? null : (row?.owner_host ?? null),
        expired: !ours && Boolean(row),
        fresh: !ours,
      };
    });
  }

  // Only the owner releases. expires_at becomes now (never later than it was), so the stop margin still
  // applies: the connector writes "not held" before it releases, but the daemon's own timer is not instant.
  function release(host, key) {
    return tx(() => {
      const row = get(
        "SELECT * FROM channel_leases WHERE channel_key = ?",
        key,
      );
      const ours = row?.owner_host === host;
      if (ours)
        run(
          "UPDATE channel_leases SET expires_at = MIN(expires_at, ?) WHERE channel_key = ?",
          clock.now(),
          key,
        );
      return {
        held: false,
        epoch: row?.epoch ?? 0,
        ttl_ms: 0,
        released: ours,
      };
    });
  }

  return {
    acquireLease: acquire,
    renewLease: acquire, // same rule: the owner extends in place, anyone else is denied until expiry + margin
    releaseLease: release,
    listLeases: () =>
      db.prepare("SELECT * FROM channel_leases ORDER BY channel_key").all(),
  };
}
