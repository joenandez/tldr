// Inbound helpers (holder side): resolve the wire address to ONE live local session (exact ids only,
// design §15 M3: no prefix fallback) and keep the sender's proxy endpoint (authority relay, runtime
// reference, provider_session_id relay:<address>@<host_id>), byte-for-byte the claim 33-C's CLI registers
// (an extra field such as authority_reference makes the second registrant fail identity_conflict).
import { Refusal } from "./relay_connector_commit.mjs";

const LIST_LIMIT = 50;
const live = (row) => row.state !== "closed" && !row.superseded_by_endpoint_id;
const addressable = (row) =>
  row.authority_name !== "relay" &&
  typeof row.provider_session_id === "string" &&
  row.provider_session_id !== "";

async function candidates(ctx, address) {
  if (address.startsWith("session:")) {
    const id = address.slice("session:".length);
    const listed = await ctx.daemon.request("endpoint.list", {
      provider_session_id: id,
      include_closed: true,
      limit: LIST_LIMIT,
    });
    return listed.endpoints.filter((e) => e.provider_session_id === id);
  }
  const [, runtime, ...cwd] = address.split(":");
  const listed = await ctx.daemon.request("endpoint.list", {
    runtime,
    authority_reference: cwd.join(":"),
    include_closed: true,
    limit: LIST_LIMIT,
  });
  return listed.endpoints;
}

// -> { principal_id, endpoint_id }, or throws a permanent Refusal (a receipt goes back, M5).
export async function resolveTarget(ctx, address) {
  const rows = (await candidates(ctx, address)).filter(addressable);
  if (rows.length === 0)
    throw new Refusal("session_not_found", `no session matches ${address}`);
  const open = rows.filter(live);
  if (open.length === 0)
    throw new Refusal("session_ended", `the session at ${address} has ended`);
  if (open.length > 1)
    throw new Refusal(
      "session_ambiguous",
      `${open.length} sessions match ${address}`,
    );
  return {
    principal_id: open[0].principal_id,
    endpoint_id: open[0].endpoint_id,
  };
}

const CACHE_MAX = 1000; // proxies remembered per process; the oldest goes first

async function registerProxy(ctx, from, ref) {
  const registration = { authority_name: "relay", external_principal_ref: ref };
  const label = ctx.peers.get(from.host) ?? from.host;
  let principal;
  try {
    principal = await ctx.daemon.request("principal.register", {
      ...registration,
      display_name: `${from.display ?? from.address}@${label}`,
    });
  } catch (error) {
    // The same sender seen under a changed display name or label: the identity stays the one registered.
    if (error.code !== "identity_conflict") throw error;
    principal = await ctx.daemon.request("principal.resolve", registration);
  }
  const endpoint = await ctx.daemon.request("endpoint.register", {
    authority_name: "relay",
    principal_id: principal.principal_id,
    runtime: "reference",
    provider_session_id: `relay:${ref}`,
  });
  const generation =
    endpoint.process_generation ??
    (
      await ctx.daemon.request("endpoint.list", {
        endpoint_id: endpoint.endpoint_id,
        limit: 1,
      })
    ).endpoints[0]?.process_generation;
  return {
    principal_id: principal.principal_id,
    endpoint_id: endpoint.endpoint_id,
    process_generation: generation,
  };
}

const DEAD = new Set(["closed", "dead", "retiring", "takeover_pending"]);

// The daemon checks a commit's generation, not the endpoint's state: a released, retired or taken-over proxy
// keeps its generation. One cheap read tells whether the remembered proxy is still the live one.
async function stillLive(ctx, proxy) {
  const listed = await ctx.daemon.request("endpoint.list", {
    endpoint_id: proxy.endpoint_id,
    limit: 1,
  });
  const row = listed.endpoints?.find(
    (e) => e.endpoint_id === proxy.endpoint_id,
  );
  return (
    row !== undefined &&
    row.process_generation === proxy.process_generation &&
    !DEAD.has(row.state)
  );
}

// The remote sender's proxy, registered once per sender (3 daemon calls) and remembered in ctx.proxyCache; each
// later mail pays one read (stillLive). `fresh` or a failed check drops the entry and registers again: a commit
// that failed with the remembered identity asks for it, and a daemon that came back clears the whole cache.
export async function ensureProxy(ctx, from, { fresh = false } = {}) {
  const ref = `${from.address}@${from.host}`;
  const cache = (ctx.proxyCache ??= new Map());
  const hit = cache.get(ref);
  if (hit && !fresh && (await stillLive(ctx, hit))) return hit;
  cache.delete(ref);
  const proxy = await registerProxy(ctx, from, ref);
  if (cache.size >= CACHE_MAX) cache.delete(cache.keys().next().value);
  cache.set(ref, proxy);
  return proxy;
}
