// `tightbeam relay enroll|status`: host identity + the grants the connector
// needs (design §2, §4.4). The token is read from a file and never logged.

import fs from "node:fs";

import { connect, writeAdminNonce } from "../client/client.mjs";
import { isHostId, isPeerLabel } from "../protocol/relay_wire.mjs";
import {
  RELAY_AUTHORITY,
  mergeRelayGrants,
  newHostKey,
  normalizeRelayUrl,
  clearPendingHostKey,
  pendingHostKey,
  readHost,
  readPeers,
  writeHost,
  writeHostKey,
  writePendingHostKey,
  writePeers,
} from "../protocol/relay_host.mjs";
import { ensureDaemon } from "./bootstrap.mjs";
import { readHookCredentials } from "./hook_credentials.mjs";

const AUTHORITY = RELAY_AUTHORITY;
const ENROLL_TIMEOUT_MS = 15_000;
export { mergeRelayGrants, normalizeRelayUrl };

export class RelayEnrollError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

const defaultLog = (line) => process.stderr.write(`${JSON.stringify(line)}\n`);

function readToken(tokenFile) {
  let token;
  try {
    token = fs.readFileSync(tokenFile, "utf8").trim();
  } catch (err) {
    throw new RelayEnrollError(
      "usage_error",
      `cannot read --token-file: ${err.code ?? err.message}`,
    );
  }
  if (!token)
    throw new RelayEnrollError("usage_error", "--token-file is empty");
  return token;
}

async function postEnroll(fetchFn, base, body) {
  let res;
  try {
    res = await fetchFn(`${base}/v0/enroll`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      // A redirect would re-send the token body to wherever it points.
      redirect: "error",
      signal: AbortSignal.timeout(ENROLL_TIMEOUT_MS),
    });
  } catch (err) {
    throw new RelayEnrollError(
      "relay_unreachable",
      `cannot reach relay ${base}: ${err.cause?.code ?? err.name}`,
    );
  }
  const json = await res.json().catch(() => null);
  if (!res.ok) {
    const code =
      typeof json?.error?.code === "string" &&
      /^[a-z][a-z0-9_]{0,63}$/.test(json.error.code)
        ? json.error.code
        : `http_${res.status}`;
    throw Object.assign(
      new RelayEnrollError(code, `relay refused enrollment: ${code}`),
      { status: res.status },
    );
  }
  const valid =
    isHostId(json?.host_id) &&
    isPeerLabel(json.label) &&
    Array.isArray(json.peers) &&
    json.peers.every((p) => isHostId(p?.host_id) && isPeerLabel(p?.label));
  if (!valid)
    throw new RelayEnrollError(
      "bad_relay_response",
      "relay enroll response is malformed",
    );
  return json;
}

async function enroll({ stateRoot, relay, tokenFile, label, fetchFn, log }) {
  if (!relay || !tokenFile)
    throw new RelayEnrollError(
      "usage_error",
      "--relay and --token-file are required to enroll",
    );
  const base = normalizeRelayUrl(relay);
  const token = readToken(tokenFile);
  requireCredentials(stateRoot);
  const key = pendingHostKey(stateRoot) ?? newHostKey();
  const t0 = Date.now();
  let res;
  try {
    res = await postEnroll(fetchFn, base, {
      token,
      public_key: key.publicKey,
      ...(label ? { label } : {}),
    });
  } catch (err) {
    // 503: the relay may have committed this key's host; the retry must present the same key (acad-54).
    if (err.status === 503) writePendingHostKey(stateRoot, key.privatePem);
    throw err;
  }
  writeHostKey(stateRoot, key.privatePem);
  clearPendingHostKey(stateRoot);
  // Host file last: it is the "enrolled" marker, so a half-written enroll retries.
  writePeers(stateRoot, res.peers);
  writeHost(stateRoot, {
    host_id: res.host_id,
    label: res.label,
    relay_url: base,
    key_fingerprint: key.fingerprint,
    enrolled_at: new Date().toISOString(),
  });
  log({
    event: "relay_enroll_done",
    params: { relay_url: base },
    result: { host_id: res.host_id, peers: res.peers.length },
    status: "ok",
    latency: Date.now() - t0,
  });
  return res;
}

const alreadyRegistered = (err) =>
  err?.code === "malformed_request" &&
  /already registered/.test(err.message ?? "");

async function withClient(stateRoot, handshake, fn) {
  const client = await connect(stateRoot);
  try {
    return await fn(client, await client.handshake(handshake));
  } finally {
    await client.close();
  }
}

const registerRelayAuthority = async (client) => {
  try {
    await client.request("authority.register", {
      name: AUTHORITY,
      description:
        "Cross-host relay proxies, created by tightbeam relay enroll",
    });
  } catch (err) {
    if (!alreadyRegistered(err)) throw err;
  }
};

// Checked before the one-use token is spent.
function requireCredentials(stateRoot) {
  const credentials = readHookCredentials(stateRoot);
  if (!credentials)
    throw new RelayEnrollError(
      "not_bootstrapped",
      'no agent app here; run "tightbeam bootstrap" first',
    );
  return credentials;
}

// authority.register is admin-only; both steps are idempotent.
async function ensureRelayGrants({ stateRoot, socketPath }) {
  const credentials = requireCredentials(stateRoot);
  await ensureDaemon(stateRoot, socketPath);
  const app = {
    appId: credentials.app_id,
    credential: { kind: "app", app_secret: credentials.app_secret },
  };
  const merged = mergeRelayGrants(
    await withClient(stateRoot, app, (_c, hs) => hs.permissions ?? []),
  );
  const admin = {
    credential: { kind: "admin", nonce: writeAdminNonce(stateRoot) },
  };
  await withClient(stateRoot, admin, async (client) => {
    await registerRelayAuthority(client);
    if (merged)
      await client.request("application.permissions.set", {
        app_id: credentials.app_id,
        permissions: merged,
      });
  });
  return merged ? "added" : "unchanged";
}

export async function runRelayEnroll({
  stateRoot,
  socketPath,
  relay,
  tokenFile,
  label,
  force = false,
  fetchFn = fetch,
  log = defaultLog,
}) {
  let existing;
  try {
    existing = readHost(stateRoot);
  } catch (err) {
    // --force is the documented repair for a malformed host.json.
    if (!force) throw err;
    existing = {};
  }
  const reuse = existing !== null && !force;
  log({
    event: "relay_enroll_start",
    params: { enrolled: existing !== null, force },
    status: reuse ? "skip_enroll" : "enroll",
  });
  if (!reuse)
    await enroll({ stateRoot, relay, tokenFile, label, fetchFn, log });
  // Grants run on a re-run too: they are a merge, and a failed first run heals.
  const grants = await ensureRelayGrants({ stateRoot, socketPath });
  const host = readHost(stateRoot);
  log({ event: "relay_enroll_grants", result: { grants }, status: "ok" });
  return {
    status: reuse ? "already_enrolled" : existing ? "re_enrolled" : "enrolled",
    host_id: host.host_id,
    label: host.label,
    relay_url: host.relay_url,
    grants,
  };
}

// No secrets: never the key, never the token.
export function relayStatus(stateRoot) {
  const host = readHost(stateRoot);
  if (!host) return { enrolled: false };
  const { host_id, label, relay_url, enrolled_at } = host;
  return {
    enrolled: true,
    host_id,
    label,
    relay_url,
    enrolled_at,
    peers: readPeers(stateRoot),
  };
}
