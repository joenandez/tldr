// Hosts bound to a signed issuer's subject, and the issuer's revocations (a cache of its list:
// the poller rebuilds it from a full fetch). The one rule: a revocation kills exactly the tokens of its
// (iss, sub) with iat < before. Every decision compares a token's iat and subject with the stored `before`,
// never with when the relay saw it, so the order of enroll, hello and feed arrival does not matter:
// enroll and hello refuse by tokenRevoked and raise the host's token_iat to the newest live token they saw;
// `remove` retires a host only if that newest token is older than `before`.
import { randomBytes } from "node:crypto";
import { RelayError } from "./errors.mjs";
import { checkPublicKey } from "./hosts.mjs";

const KINDS = new Set(["signout", "remove"]);

// d: { db, iso, tx, retireIn, peersOf } (the store's).
const revocation = (d, iss, sub) =>
  d.db
    .prepare("SELECT * FROM issuer_revocations WHERE iss = ? AND sub = ?")
    .get(iss, sub);

const tokenRevoked = (d, { iss, sub, iat }) => {
  const r = revocation(d, iss, sub);
  return Boolean(r) && iat * 1000 < Date.parse(r.revoked_before);
};

// token_iat is a TEXT column (schema addColumn): compare it only through CAST, or MAX() sorts text above numbers.
// The host's newest live token (never lowered): a fresh token seen in the poll gap keeps the host alive.
const noteTokenIat = (d, hostId, iat) =>
  d.db
    .prepare(
      "UPDATE hosts SET token_iat = MAX(COALESCE(CAST(token_iat AS REAL), 0), ?) WHERE host_id = ?",
    )
    .run(iat, hostId);

// A key belongs to one (iss, sub) for life: a token for another subject must never take it over.
const keyElsewhere = (d, { iss, sub }, publicKey) =>
  d.db
    .prepare(
      "SELECT 1 FROM hosts WHERE public_key = ? AND (issuer IS NOT ? OR subject IS NOT ?)",
    )
    .get(publicKey, iss, sub);

const liveHost = (d, iss, sub) =>
  d.db
    .prepare(
      "SELECT * FROM hosts WHERE issuer = ? AND subject = ? AND revoked_at IS NULL",
    )
    .get(iss, sub);

function insertHost(d, { hostId, label, publicKey, claims }) {
  const { iss, sub, scope, acct, iat } = claims;
  d.db
    .prepare(
      "INSERT INTO hosts (host_id, label, public_key, created_at, issuer, subject, scope, account, token_iat) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .run(hostId, label, publicKey, d.iso(), iss, sub, scope, acct, iat);
}

// The live host of (iss, sub): same key -> it; new key -> rebound (`rotated` = its host_id, so the caller
// closes the old socket); none -> a new host with an opaque label (a removed subject must not clash).
function bindHost(d, claims, publicKey) {
  const { iss, sub } = claims;
  if (tokenRevoked(d, claims)) throw new RelayError("token_revoked");
  if (keyElsewhere(d, claims, publicKey)) throw new RelayError("key_in_use");
  const live = liveHost(d, iss, sub);
  const rotated = Boolean(live) && live.public_key !== publicKey;
  if (rotated)
    d.db
      .prepare("UPDATE hosts SET public_key = ? WHERE host_id = ?")
      .run(publicKey, live.host_id);
  const hostId = live?.host_id ?? `hst_${randomBytes(16).toString("hex")}`;
  const label = live?.label ?? `h-${randomBytes(6).toString("hex")}`;
  if (live) noteTokenIat(d, hostId, claims.iat);
  else insertHost(d, { hostId, label, publicKey, claims });
  return {
    host_id: hostId,
    label,
    peers: d.peersOf(hostId),
    issuer: true,
    ...(rotated ? { rotated: hostId } : {}),
  };
}

function enrollSigned(d, { claims, publicKey }) {
  checkPublicKey(publicKey);
  return d.tx(() => bindHost(d, claims, publicKey));
}

const wellFormed = (sub, t) =>
  typeof sub === "string" && sub !== "" && !Number.isNaN(t);

const saveRevocation = (d, { iss, sub, at, kind }) =>
  d.db
    .prepare(
      `INSERT INTO issuer_revocations (iss, sub, revoked_before, kind, received_at) VALUES (?, ?, ?, ?, ?)
       ON CONFLICT (iss, sub) DO UPDATE SET revoked_before = excluded.revoked_before, kind = excluded.kind,
         received_at = excluded.received_at`,
    )
    .run(iss, sub, at, kind, d.iso());

// Hosts the revocation retires: those whose newest live token was issued before `at`, whenever the relay saw it.
// A row with no token_iat has no proven token: it is retired. The ids returned are the senders to nudge.
const retireSubject = (d, { iss, sub }, at) =>
  d.db
    .prepare(
      `SELECT host_id FROM hosts WHERE issuer = ? AND subject = ? AND revoked_at IS NULL
         AND COALESCE(CAST(token_iat AS REAL), 0) * 1000 < ?`,
    )
    .all(iss, sub, Date.parse(at))
    .flatMap((h) => d.retireIn(h.host_id, { code: "host_revoked" }));

// hello: a signed host must present a live token of its own subject; a live one raises the host's token_iat.
function acceptToken(d, host, claims) {
  const own =
    claims && claims.iss === host.issuer && claims.sub === host.subject;
  if (!own) return "token_invalid";
  if (tokenRevoked(d, claims)) return "token_revoked";
  noteTokenIat(d, host.host_id, claims.iat);
  return null;
}

// { sub, retired } when the row changed anything (retired: the senders to nudge), else null. `before` only
// moves forward, but a remove retires by its own `before` even after a newer signout: feed order must not matter.
function applyRow(d, iss, { sub, before, kind }) {
  const t = Date.parse(before);
  if (!wellFormed(sub, t) || !KINDS.has(kind)) return null;
  const at = new Date(t).toISOString();
  const cur = revocation(d, iss, sub);
  const newer = !cur || Date.parse(cur.revoked_before) < t;
  if (newer) saveRevocation(d, { iss, sub, at, kind });
  const retired = kind === "remove" ? retireSubject(d, { iss, sub }, at) : [];
  return newer || retired.length ? { sub, retired } : null;
}

// One transaction. A row applies only if its `before` moves forward (overlap is a no-op). `remove` retires
// the subject's live hosts whose newest token is older than `before`.
const applyRevocations = (d, iss, rows) =>
  d.tx(() => {
    const applied = rows.map((row) => applyRow(d, iss, row)).filter(Boolean);
    return {
      subs: applied.map((a) => a.sub),
      notify: [...new Set(applied.flatMap((a) => a.retired))],
    };
  });

export const signedApi = (d) => ({
  revocation: (iss, sub) => revocation(d, iss, sub),
  tokenRevoked: (iss, sub, iat) => tokenRevoked(d, { iss, sub, iat }),
  enrollSigned: (arg) => enrollSigned(d, arg),
  acceptToken: (host, claims) => acceptToken(d, host, claims),
  applyRevocations: (iss, rows) => applyRevocations(d, iss, rows),
  hostsOfSubject: (iss, sub) =>
    d.db
      .prepare("SELECT host_id FROM hosts WHERE issuer = ? AND subject = ?")
      .all(iss, sub)
      .map((h) => h.host_id),
});
