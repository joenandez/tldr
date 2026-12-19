// Flapping: two clones that both fail to echo a probe take the identity from each other in turn, and each
// supersession alone looks like an ordinary reconnect. Counting them per host flags the pair, so one host's mail
// is not split across two machines unnoticed.
export const FLAP_SUPERSESSIONS = 3;
export const FLAP_WINDOW_MS = 60_000;
const MAX_TRACKED = 16; // timestamps kept per host

// A socket was replaced because it did not echo a probe. In memory only: a relay restart forgets the count, which
// delays a flag and nothing else. Each host keeps at most MAX_TRACKED timestamps, pruned by the window on every
// note, and there is one entry per enrolled host.
export function noteSupersession(ctx, hostId) {
  const flaps = (ctx.flaps ??= new Map());
  const now = ctx.clock.now();
  const recent = [...(flaps.get(hostId) ?? []), now]
    .filter((at) => now - at < FLAP_WINDOW_MS)
    .slice(-MAX_TRACKED);
  flaps.set(hostId, recent);
  if (recent.length < FLAP_SUPERSESSIONS) return;
  ctx.store.setConflict(hostId, "flapping"); // also while it goes on: conflict_at is the latest supersession
  ctx.log("relay_host_flapping", {
    host_id: hostId,
    count: recent.length,
    window_ms: FLAP_WINDOW_MS,
  });
}
