// `tightbeam relay enroll|status`: host identity + the grants the connector
// needs (design §2, §4.4). The token is read from a file and never logged.

import { connect, writeAdminNonce } from "../client/client.mjs";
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
import {
  RelayEnrollError,
  existingPlan,
  readToken,
  issuerHostFields,
  issuerStatus,
} from "./relay_enroll_issuer.mjs";
import { postEnroll, replaySigned } from "./relay_enroll_post.mjs";

const AUTHORITY = RELAY_AUTHORITY;
export { RelayEnrollError, mergeRelayGrants, normalizeRelayUrl };

const defaultLog = (line) => process.stderr.write(`${JSON.stringify(line)}\n`);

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
    res = await postEnroll({
      fetchFn,
      base,
      body: { token, public_key: key.publicKey, ...(label ? { label } : {}) },
    });
  } catch (err) {
    // 503: the relay may have committed this key's host; the retry must present the same key.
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
    ...issuerHostFields(res, tokenFile, token),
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

function readExisting(stateRoot, force) {
  try {
    return readHost(stateRoot);
  } catch (err) {
    // --force is the documented repair for a malformed host.json.
    if (!force) throw err;
    return {};
  }
}

const outcomeOf = (reuse, existing) =>
  reuse ? "already_enrolled" : existing ? "re_enrolled" : "enrolled";

export async function runRelayEnroll({
  stateRoot,
  socketPath,
  relay,
  tokenFile,
  label,
  reenroll = false,
  force: forceFlag = false,
  fetchFn = fetch,
  log = defaultLog,
}) {
  const force = forceFlag || reenroll;
  const existing = readExisting(stateRoot, force);
  const reuse = existing !== null && !force;
  const plan = reuse ? existingPlan({ existing, relay, tokenFile }) : "enroll";
  log({
    event: "relay_enroll_start",
    params: { enrolled: existing !== null, force },
    status: reuse ? "skip_enroll" : "enroll",
  });
  if (plan === "token_file")
    await replaySigned({ stateRoot, existing, tokenFile, fetchFn, log });
  if (!reuse)
    await enroll({ stateRoot, relay, tokenFile, label, fetchFn, log });
  // Grants run on a re-run too: they are a merge, and a failed first run heals.
  const grants = await ensureRelayGrants({ stateRoot, socketPath });
  const host = readHost(stateRoot);
  log({ event: "relay_enroll_grants", result: { grants }, status: "ok" });
  return {
    status: outcomeOf(reuse, existing),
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
    ...issuerStatus(host, stateRoot),
  };
}
