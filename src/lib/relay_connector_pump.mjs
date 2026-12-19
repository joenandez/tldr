/* eslint-disable no-await-in-loop -- proxies are pumped one after the other by design */
// The outbound side of a connector tick: discover proxies, subscribe to the new ones, pump what is dirty.
// outboundNow is the same pump run inside a paced inbound page, only when something is waiting.
import {
  discoverProxies,
  pumpProxy,
  resumeFailing,
  sweepExhausted,
} from "./relay_connector_outbound.mjs";

// Discovery every tick; a proxy new to this process is subscribed (events are best-effort) and swept.
async function refreshProxies(ctx) {
  const found = await discoverProxies(ctx);
  for (const proxy of found) {
    ctx.proxies.set(proxy.endpoint_id, proxy);
    if (ctx.subscribed.has(proxy.principal_id)) continue;
    await ctx.daemon.request("inbox.subscribe", {
      principal_id: proxy.principal_id,
    });
    ctx.subscribed.add(proxy.principal_id);
    ctx.dirty.add(proxy.endpoint_id);
  }
}

async function pumpDirty(ctx, sweep) {
  for (const id of [...ctx.dirty]) {
    const proxy = ctx.proxies.get(id);
    ctx.dirty.delete(id);
    if (!proxy) continue;
    if (sweep) await sweepExhausted(ctx, proxy);
    if ((await pumpProxy(ctx, proxy)) === "blocked") ctx.dirty.add(id);
  }
}

// Proxies whose head was backing off become dirty again once the wait is over.
function wakeWaiting(ctx) {
  for (const [id, at] of ctx.waiting ?? [])
    if (at <= Date.now()) {
      ctx.waiting.delete(id);
      ctx.dirty.add(id);
    }
}

export async function outboundTick(ctx, sweep) {
  await refreshProxies(ctx);
  wakeWaiting(ctx);
  if (sweep) for (const id of ctx.proxies.keys()) ctx.dirty.add(id);
  await resumeFailing(ctx);
  await pumpDirty(ctx, sweep);
}

export async function outboundNow(ctx) {
  if (ctx.dirty.size === 0 && !ctx.discover) return;
  ctx.discover = false;
  await outboundTick(ctx, false);
}
