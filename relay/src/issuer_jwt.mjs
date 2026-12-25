// Compact JWT verify for the signed issuer. EdDSA (Ed25519) only, configured kid only, no
// network. Every refusal is token_invalid so a caller learns nothing about which check failed.
import { createPublicKey, verify } from "node:crypto";
import { RelayError } from "./errors.mjs";

const SKEW_S = 300; // iat may be at most 5 min ahead of our clock

const invalid = () => new RelayError("token_invalid");

// raw: { "<kid>": { iss, spki: <base64 DER SPKI> } } -> Map kid -> { iss, key }
export function loadIssuerKeys(raw) {
  const keys = new Map();
  for (const [kid, { iss, spki }] of Object.entries(raw ?? {})) {
    const key = createPublicKey({
      key: Buffer.from(spki, "base64"),
      format: "der",
      type: "spki",
    });
    if (key.asymmetricKeyType !== "ed25519")
      throw new Error(`issuer key ${kid} is not Ed25519`);
    if (typeof iss !== "string" || !iss)
      throw new Error(`issuer key ${kid} has no iss`);
    keys.set(kid, { iss, key });
  }
  return keys;
}

const part = (s) => JSON.parse(Buffer.from(s, "base64url").toString("utf8"));

// Returns the claims plus kid; throws RelayError("token_invalid").
// audience: when the relay runs with --audience, aud must match (string or array); else aud is ignored.
export function verifyJwt(token, keys, { typ, now, audience = null }) {
  const segs = String(token).split(".");
  if (segs.length !== 3) throw invalid();
  let header, claims;
  try {
    header = part(segs[0]);
    claims = part(segs[1]);
  } catch {
    throw invalid();
  }
  const k = keys.get(header?.kid);
  if (!k || header.alg !== "EdDSA" || header.typ !== typ) throw invalid();
  const ok = verify(
    null,
    Buffer.from(`${segs[0]}.${segs[1]}`),
    k.key,
    Buffer.from(segs[2], "base64url"),
  );
  if (!ok || claims?.iss !== k.iss) throw invalid();
  if (typeof claims.sub !== "string" || !claims.sub) throw invalid();
  if (typeof claims.iat !== "number" || claims.iat > now / 1000 + SKEW_S)
    throw invalid();
  if (audience && ![claims.aud].flat().includes(audience)) throw invalid();
  return { ...claims, kid: header.kid };
}
