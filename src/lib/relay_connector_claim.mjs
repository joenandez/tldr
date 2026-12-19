// Claiming the head delivery of a proxy (design §5.2 + §15 B1): by delivery_id, and giving back a claim that an
// earlier (killed) process of this connector still holds.
// A claim a previous (killed) process of this connector still holds would block the head until its lease
// ends. Its token is in the map, so the new process gives it back at once (a plain release: the push may
// have left, and the relay dedupes a re-push). Never touches this process's own claims.
async function reclaimOwn(ctx, deliveryId) {
  const saved = ctx.map.kv(`claim:${deliveryId}`);
  const { boot, token } = saved ? JSON.parse(saved) : {};
  if (!token || boot === ctx.bootId) return;
  try {
    await ctx.daemon.request("delivery.release", {
      delivery_id: deliveryId,
      token,
    });
    ctx.log({
      event: "relay_claim_reclaimed",
      status: "ok",
      params: { delivery_id: deliveryId },
    });
  } catch (error) {
    if (error.code !== "claim_expired")
      ctx.log({
        event: "relay_claim_reclaim_failed",
        status: "error",
        params: { delivery_id: deliveryId },
        result: { code: error.code },
      });
  }
  ctx.map.delKv(`claim:${deliveryId}`);
}

// Claims the head by delivery_id; null when it is leased (a live claimant, or a crashed one: wait or reclaim).
export async function claimHead(ctx, proxy, head) {
  try {
    const claim = await ctx.daemon.request("delivery.claim", {
      endpoint_id: proxy.endpoint_id,
      delivery_id: head.delivery_id,
      lease_ms: ctx.leaseMs,
    });
    ctx.map.setKv(
      `claim:${head.delivery_id}`,
      JSON.stringify({ boot: ctx.bootId, token: claim.token }),
    );
    return { ...claim, delivery_id: head.delivery_id };
  } catch (error) {
    if (error.code !== "claim_held") throw error;
    await reclaimOwn(ctx, head.delivery_id);
    return null;
  }
}
