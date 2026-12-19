// Remote agent addresses (acad-33, design §3 + §15 address rule): `session:<id>@<host>`
// and `agent:<runtime>:<cwd>@<host>`. Parsing is a no-op until the machine is enrolled
// (`<state-root>/relay/host.json` exists). Resolution registers a local proxy
// principal+endpoint in authority `relay`; it never touches the network.

import { readHost, readPeers } from "../protocol/relay_host.mjs";
import { isWireAddress } from "../protocol/relay_wire.mjs";

import { AgentCommandError } from "./agent_commands.mjs";
import { tightbeamRecipeCommand } from "./package_context.mjs";

const HOST_ID_RE = /^hst_[0-9a-f]{32}$/;
const LABEL_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;
// Full session ids are UUIDs (claude, codex UUIDv7, copilot); a prefix cannot resolve on the far host.
const SESSION_ID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const ADDRESS_FORM_RE = /^(session|agent|academy|new):/;
const PROXY_PREFIX = "relay:";
const RELAY_AUTHORITY = "relay";

let knownStateRoot = null; // display only: lets threads/status name a proxy by its peer label

export function rememberStateRoot(stateRoot) {
  knownStateRoot = stateRoot ?? knownStateRoot;
}

function debugLog(fields) {
  if (process.env.TIGHTBEAM_HOOK_DEBUG)
    process.stderr.write(
      `${JSON.stringify({ component: "tightbeam-agent", ...fields })}\n`,
    );
}

// A malformed relay file must never break local addressing: treat it as not enrolled.
function readOrNull(read, stateRoot, file) {
  try {
    return read(stateRoot);
  } catch (error) {
    debugLog({
      event: "remote_address.read",
      params: { file },
      result: { code: error?.code ?? "error", message: error?.message },
      status: "unreadable",
    });
    return null;
  }
}

export function readRelayIdentity(stateRoot) {
  if (!stateRoot) return null;
  const host = readOrNull(readHost, stateRoot, "host.json");
  if (typeof host?.host_id !== "string") return null;
  const peers = readOrNull(readPeers, stateRoot, "peers.json");
  return { host, peers: Array.isArray(peers) ? peers : [] };
}

export function remoteUsage(message, details) {
  throw new AgentCommandError("usage_error", message, {
    ...(details ? { details } : {}),
    next_action: `${tightbeamRecipeCommand()} agent --help`,
  });
}

const isHost = (entry, suffix) =>
  entry?.host_id === suffix || entry?.label === suffix;

function hostNamed(identity, suffix) {
  const peer = identity?.peers.find((entry) => isHost(entry, suffix));
  if (identity && isHost(identity.host, suffix)) return { host: null };
  if (peer) return { host: { host_id: peer.host_id } };
  if (identity && HOST_ID_RE.test(suffix))
    remoteUsage(
      `unknown_host: ${suffix} is not a peer of this host; list peers with \`${tightbeamRecipeCommand()} relay status\``,
      { reason: "unknown_host", host: suffix },
    );
  return null;
}

/**
 * Splits a trailing `@<host>` off an address. Returns null (parse the whole value as today)
 * unless the machine is enrolled and the text after the last `@` names this host or a peer.
 * `{host: null}` means this host (strip to the local form); `{host: {host_id}}` a peer (the label is display only:
 * a relabel must not move invocation fingerprints).
 * An `hst_` id that names nobody is usage_error `unknown_host`.
 */
export function splitHost(value, stateRoot) {
  const at = value.lastIndexOf("@");
  const suffix = value.slice(at + 1);
  const shaped =
    at > 0 &&
    ADDRESS_FORM_RE.test(value) &&
    (HOST_ID_RE.test(suffix) || LABEL_RE.test(suffix));
  const named = shaped ? hostNamed(readRelayIdentity(stateRoot), suffix) : null;
  return named && { base: value.slice(0, at), ...named };
}

/** Remote targets are only for send and request; the parser says so before any daemon call. */
export function requireLocalOnly(address, what) {
  if (address?.host)
    remoteUsage(
      `${what} cannot take a remote @host address; only agent send and agent request can`,
    );
}

const localForm = (target) =>
  target.kind === "session" ? `session:${target.id}` : `agent:${target.ref}`;

/** Refuses, before any write, a remote target the far host could never resolve. */
export function requireWireTarget(address) {
  if (address.kind === "session" && !SESSION_ID_RE.test(address.id))
    remoteUsage(
      "a remote session address needs the full session id (a UUID), not a prefix",
      { reason: "session_id_not_full" },
    );
  if (!isWireAddress(localForm(address)))
    remoteUsage(
      `${localForm(address)} is not a valid cross-host address (no whitespace or @ in a session id; agent:<runtime>:<cwd>)`,
      { reason: "invalid_wire_address" },
    );
}

const peerLabel = (hostId) =>
  readRelayIdentity(knownStateRoot)?.peers.find(
    (entry) => entry.host_id === hostId,
  )?.label ?? hostId;

export const remoteLabel = (target) =>
  `${localForm(target)}@${peerLabel(target.host.host_id)}`;

async function registerProxyPrincipal(client, ref, display) {
  const claim = {
    authority_name: RELAY_AUTHORITY,
    external_principal_ref: ref,
  };
  try {
    return (
      await client.request("principal.register", {
        ...claim,
        display_name: display,
      })
    ).principal_id;
  } catch (error) {
    // A peer relabelled since the first send: the proxy is the same identity under its first display name.
    if (error?.code !== "identity_conflict") throw error;
    return (await client.request("principal.resolve", claim)).principal_id;
  }
}

/** Registers (idempotently) the proxy that stands for a remote session; the delivery to it is the outbox. */
export async function resolveRemoteAddress(
  client,
  target,
  { log = debugLog } = {},
) {
  const started = Date.now();
  const ref = `${localForm(target)}@${target.host.host_id}`;
  const display = remoteLabel(target);
  const principalId = await registerProxyPrincipal(client, ref, display);
  const { endpoint_id: endpointId } = await client.request(
    "endpoint.register",
    {
      authority_name: RELAY_AUTHORITY,
      principal_id: principalId,
      runtime: "reference",
      provider_session_id: `${PROXY_PREFIX}${ref}`,
    },
  );
  log({
    event: "agent_address.resolve",
    params: { form: target.kind, host_id: target.host.host_id },
    result: { proxy: true },
    status: "resolved",
    latency_ms: Date.now() - started,
  });
  return {
    principal_id: principalId,
    endpoint_id: endpointId,
    resolved: {
      session_id: display,
      runtime: "remote",
      cwd: null,
      state: "remote",
    },
  };
}

// authorityName is checked when the caller has it (endpoint rows); display callers only hold the id.
export const isProxySession = (providerSessionId, authorityName) =>
  typeof providerSessionId === "string" &&
  providerSessionId.startsWith(PROXY_PREFIX) &&
  (authorityName === undefined || authorityName === RELAY_AUTHORITY);

/** `<address>@<label>` for a proxy's provider_session_id (`relay:<address>@<host_id>`), else null. */
export function proxyDisplay(providerSessionId) {
  if (!isProxySession(providerSessionId)) return null;
  const body = providerSessionId.slice(PROXY_PREFIX.length);
  const at = body.lastIndexOf("@");
  return `${body.slice(0, at)}@${peerLabel(body.slice(at + 1))}`;
}
