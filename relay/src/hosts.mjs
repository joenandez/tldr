// Hosts + enrollment tokens. Pure SQL over a node:sqlite handle.
import { createHash, createPublicKey, randomBytes } from "node:crypto";
import { RelayError } from "./errors.mjs";

export const LABEL_RE = /^(?!hst_)[a-z0-9][a-z0-9-]{0,62}$/; // same as relay_wire LABEL_RE
const TOKEN_TTL_MS = 3600_000;
const sha256 = (s) => createHash("sha256").update(s).digest("hex");

function checkPublicKey(b64) {
  try {
    const key = createPublicKey({
      key: Buffer.from(b64, "base64"),
      format: "der",
      type: "spki",
    });
    if (key.asymmetricKeyType === "ed25519") return;
  } catch {
    // falls through to the refusal below
  }
  throw new RelayError("bad_request", "public_key is not an Ed25519 SPKI key");
}

function checkToken(row, nowIso) {
  if (!row) throw new RelayError("token_invalid");
  if (row.used_at) throw new RelayError("token_used");
  if (row.expires_at <= nowIso) throw new RelayError("token_expired");
}

// acad-110: a re-enroll token names the host it replaces; only a live host can be replaced. retire(by)
// retires it (in the caller's transaction) and returns the senders to nudge.
function replacement(getHost, retireIn, id) {
  if (!id) return { id: null, retire: () => [] };
  const h = getHost(id);
  if (!h || h.revoked_at) throw new RelayError("replace_target_invalid");
  return {
    id: h.host_id,
    retire: (by) => retireIn(h.host_id, { code: "host_replaced", by }),
  };
}

export function hostsApi({ db, iso, tx, retireIn }) {
  const get = (sql, ...a) => db.prepare(sql).get(...a);
  const all = (sql, ...a) => db.prepare(sql).all(...a);
  const run = (sql, ...a) => db.prepare(sql).run(...a);
  const getHost = (id) => get("SELECT * FROM hosts WHERE host_id = ?", id);
  const peersOf = (id) =>
    all(
      "SELECT host_id, label FROM hosts WHERE revoked_at IS NULL AND host_id != ? ORDER BY created_at, host_id",
      id,
    );

  function createToken({ label, ttlMs = TOKEN_TTL_MS, replaces = null }) {
    if (!LABEL_RE.test(label ?? ""))
      throw new RelayError("bad_request", "invalid label");
    const target = replacement(getHost, retireIn, replaces).id;
    const token = `tlr_${randomBytes(32).toString("base64url")}`;
    const expires = new Date(Date.parse(iso()) + ttlMs).toISOString();
    run(
      "INSERT INTO enroll_tokens (token_hash, label, expires_at, replaces) VALUES (?, ?, ?, ?)",
      sha256(token),
      label,
      expires,
      target,
    );
    return token;
  }

  // replay: a used token plus the same key returns the host that token created. A durable relay may
  // answer 503 after the row committed; without this the retry would be token_used and lock the host out.
  function enroll({ token, publicKey, label, replay = false }) {
    return tx(() => {
      const row = get(
        "SELECT * FROM enroll_tokens WHERE token_hash = ?",
        sha256(String(token)),
      );
      const again =
        replay &&
        row?.host_id &&
        get(
          "SELECT host_id, label FROM hosts WHERE host_id = ? AND public_key = ? AND revoked_at IS NULL",
          row.host_id,
          publicKey,
        );
      if (again)
        return {
          host_id: again.host_id,
          label: again.label,
          peers: peersOf(again.host_id),
        };
      checkToken(row, iso());
      const chosen = label ?? row.label;
      if (!LABEL_RE.test(chosen))
        throw new RelayError("bad_request", "invalid label");
      checkPublicKey(publicKey);
      const swap = replacement(getHost, retireIn, row.replaces);
      if (get("SELECT 1 AS x FROM hosts WHERE label = ?", chosen))
        throw new RelayError("label_taken");
      const hostId = `hst_${randomBytes(16).toString("hex")}`;
      run(
        "INSERT INTO hosts (host_id, label, public_key, created_at) VALUES (?, ?, ?, ?)",
        hostId,
        chosen,
        publicKey,
        iso(),
      );
      run(
        "UPDATE enroll_tokens SET used_at = ?, host_id = ? WHERE token_hash = ?",
        iso(),
        hostId,
        row.token_hash,
      );
      // In the same transaction: the old identity takes no more mail, and its queued mail fails back.
      return {
        host_id: hostId,
        label: chosen,
        peers: peersOf(hostId),
        notify: swap.retire(hostId),
      };
    });
  }

  const WAKE_COLS = {
    state: "wake_state",
    attempts: "wake_attempts",
    next_at: "wake_next_at",
    reason: "wake_reason",
  };
  function setWake(id, patch) {
    const keys = Object.keys(patch);
    const sets = keys.map((k) => `${WAKE_COLS[k]} = ?`).join(", ");
    run(
      `UPDATE hosts SET ${sets} WHERE host_id = ?`,
      ...keys.map((k) => patch[k]),
      id,
    );
  }

  return {
    createToken,
    enroll,
    getHost,
    peersOf,
    setWake,
    findHost: (ref) =>
      get("SELECT * FROM hosts WHERE host_id = ? OR label = ?", ref, ref),
    listHosts: () => all("SELECT * FROM hosts ORDER BY created_at, host_id"),
    revoke: (id) =>
      run(
        "UPDATE hosts SET revoked_at = COALESCE(revoked_at, ?) WHERE host_id = ?",
        iso(),
        id,
      ),
    touchSeen: (id) =>
      run("UPDATE hosts SET last_seen_at = ? WHERE host_id = ?", iso(), id),
    setConflict: (id, reason = "duplicate_hello") =>
      run(
        "UPDATE hosts SET conflict_at = ?, conflict_reason = ? WHERE host_id = ?",
        iso(),
        reason,
        id,
      ),
    clearConflict: (id) =>
      run(
        "UPDATE hosts SET conflict_at = NULL, conflict_reason = NULL WHERE host_id = ?",
        id,
      ),
  };
}
