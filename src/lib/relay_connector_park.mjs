/* eslint-disable no-await-in-loop -- parked conversations retry one after the other by design */
// Parking and the ack cursor (M3). The read cursor (ctx.afterSeq) runs ahead of the ack cursor (ctx.ackedSeq)
// while a conversation is parked: its mail is held in memory in order, retried every tick, and the relay keeps
// it (the ack never passes it), so nothing is dropped and a restart re-reads it from the ack cursor.

// blocked_unread is the daemon's fence, not the frame's fault, but it must not hold every other
// conversation forever: past blockedHoldMs the mail is parked.
export function heldTooLong(ctx, { seq, env }, error) {
  if (error.code !== "blocked_unread" || !env.thread) return false;
  const since = ctx.blockedSince.get(env.id) ?? Date.now();
  ctx.blockedSince.set(env.id, since);
  if (Date.now() - since < ctx.config.blockedHoldMs) return false;
  if (!ctx.parked.has(env.thread))
    ctx.log({
      event: "relay_inbound_parked",
      status: "warn",
      params: { id: env.id, seq },
      result: { held_ms: Date.now() - since },
    });
  return true;
}

// "done", "stop" (hold everything after it) or "parked". A conversation with a parked mail waits behind it.
export async function applyOrPark(ctx, mail, apply) {
  const { thread } = mail.env;
  const waiting = thread ? ctx.parked.get(thread) : null;
  if (waiting) {
    // The express lane may have parked this very mail before the page reaches it.
    if (!waiting.some((m) => m.env.id === mail.env.id)) waiting.push(mail);
    return "parked";
  }
  const result = await apply(ctx, mail);
  if (result !== "park") return result;
  ctx.parked.set(thread, [mail]);
  return "parked";
}

// Parked conversations retry from their oldest mail, in order; one that commits releases the rest.
export async function retryParked(ctx, apply) {
  for (const [thread, list] of [...ctx.parked]) {
    while (list.length > 0 && (await apply(ctx, list[0])) === "done")
      list.shift();
    if (list.length === 0) ctx.parked.delete(thread);
  }
}

// What the relay may drop: everything up to the oldest parked mail, else everything read.
export async function ackProgress(ctx, pacedMs) {
  const oldest = Math.min(
    ...[...ctx.parked.values()].map((list) => list[0].seq),
    Infinity,
  );
  const through = Math.min(ctx.afterSeq, oldest - 1);
  if (through <= ctx.ackedSeq) return;
  await ctx.link.ack(through);
  ctx.ackedSeq = through;
  ctx.log({
    event: "relay_ack",
    status: "ok",
    params: { through_seq: through },
    result: { paced_ms: pacedMs, parked: ctx.parked.size },
  });
}
