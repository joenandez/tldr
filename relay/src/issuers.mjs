// The relay's pluggable token issuers. `local` is the relay's own one-use tlr_ token (self-host
// admin, store.enroll); `signed` is an EdDSA JWT from an external issuer (Subspace) verified offline
// against --issuer-keys. The relay never calls an issuer.
import { readFileSync } from "node:fs";
import { RelayError } from "./errors.mjs";
import { loadIssuerKeys, verifyJwt } from "./issuer_jwt.mjs";

export const TOKEN_TYP = "tldr-relay+jwt";
const SCOPES = new Set(["host", "mac"]);

export const isLocalToken = (token) => String(token).startsWith("tlr_");

// keys: Map from loadIssuerKeys (empty = signed tokens refused). audience: --audience or null.
export function createIssuers({
  keys = new Map(),
  audience = null,
  now = Date.now,
} = {}) {
  return {
    // The iss values the pinned keys vouch for (the revocation feed must belong to one of them).
    issuerNames: [...new Set([...keys.values()].map((k) => k.iss))],
    // Claims of a signed relay token: { iss, sub, scope, acct, iat (seconds, may be fractional) }.
    verifyToken(token) {
      const c = verifyJwt(token, keys, {
        typ: TOKEN_TYP,
        now: now(),
        audience,
      });
      if (!SCOPES.has(c.scope)) throw new RelayError("token_invalid");
      return {
        iss: c.iss,
        sub: c.sub,
        scope: c.scope,
        acct: typeof c.acct === "string" ? c.acct : null,
        iat: c.iat,
      };
    },
  };
}

// --issuer-keys <file>: { "<kid>": { "iss": "...", "spki": "<base64 DER>" } }. Public keys only.
export function issuersFromFile(file, audience = null) {
  const keys = file
    ? loadIssuerKeys(JSON.parse(readFileSync(file, "utf8")))
    : new Map();
  return createIssuers({ keys, audience });
}
