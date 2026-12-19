// Catch-up pacing (A10) and what keeps it from delaying live work (H1). A backlog (a full page) is committed
// at a fraction of full speed: after each commit the connector pauses busy * (1/duty - 1), so the daemon, which
// serves everyone from one synchronous database, is busy with the catch-up about `catchupDuty` of the time.
// The pause is where the rest of the connector runs:
//   - replies to push (outbound) are pumped every slice, never held behind the page;
//   - the relay mailbox beyond the page is scanned for mail that needs a turn (wakeNeeded). Such mail is
//     committed ahead of the page, newest first, still paced and only when no earlier mail of its conversation
//     is waiting (per-conversation order holds: the last mail seen of a thread must be committed or rejected, and
//     the thread not parked). The page still commits everything, in order, and acks it.
// A short page (normal traffic) is never paced. A SIGTERM ends the pause within one slice (L7).
/* eslint-disable no-await-in-loop -- slices and candidates run one after the other by design */
import { wakeNeeded } from "../../messaging/src/protocol/relay_wire.mjs";
import { applyOrPark } from "./relay_connector_park.mjs";

export const SLICE_MS = 100;
export const EXPRESS_MAX = 20; // candidates kept (the newest); the page still reaches every other mail
const SCAN_LIMIT = 50;

export const dutyOf = (ctx) => {
  const duty = ctx.config?.catchupDuty;
  return duty > 0 && duty < 1 ? duty : null;
};

// Called with a full page: express scanning starts after it. A thread is blocked while the last mail seen of it
// (x.last: thread -> global id) is not yet committed or rejected, or while the thread is parked: a later mail of
// the same conversation never overtakes an earlier one, but once the earlier one is done the next may go.
export function startExpress(ctx, mails) {
  const last = mails.at(-1).seq;
  const x = (ctx.express ??= { cursor: 0, last: new Map(), candidates: [] });
  if (x.cursor >= last) return;
  x.cursor = last;
  for (const { env } of mails) if (env.thread) x.last.set(env.thread, env.id);
}

const settled = (ctx, gid) =>
  ["committed", "rejected"].includes(ctx.map.inbound(gid)?.state);

function blocked(ctx, thread) {
  const gid = ctx.express.last.get(thread);
  return ctx.parked.has(thread) || (gid !== undefined && !settled(ctx, gid));
}

async function scan(ctx) {
  const x = ctx.express;
  if (!x || x.cursor >= ctx.headSeq) return;
  const { mails, head_seq: head } = await ctx.link.pull(x.cursor, SCAN_LIMIT);
  ctx.headSeq = Math.max(ctx.headSeq, head);
  for (const mail of mails) {
    x.cursor = mail.seq;
    const { thread } = mail.env;
    if (!thread) continue; // receipts carry no thread and never block one
    // Every mail seen becomes the thread's last, offered or not: a skipped one still holds the later ones back.
    const free = !blocked(ctx, thread);
    x.last.set(thread, mail.env.id);
    if (free && wakeNeeded(mail.env)) x.candidates.push(mail);
  }
  if (x.candidates.length > EXPRESS_MAX)
    x.candidates.splice(0, x.candidates.length - EXPRESS_MAX);
}

// The newest candidate nobody has committed yet, or null.
export function takeExpress(ctx) {
  const list = ctx.express?.candidates ?? [];
  while (list.length > 0) {
    const mail = list.pop();
    if (!ctx.map.inbound(mail.env.id)?.state) return mail;
  }
  return null;
}

// Pauses `ms` in slices; each slice pumps replies and scans ahead. Returns the pause taken.
export async function pause(ctx, ms) {
  let left = ms;
  while (left > 0 && !ctx.signal?.aborted) {
    const started = Date.now();
    await ctx.outboundNow?.();
    await scan(ctx);
    const slice = Math.min(left, SLICE_MS);
    await ctx.sleep(slice);
    left -= Math.max(slice, Date.now() - started);
  }
  return ms - Math.max(left, 0);
}

// Only inside a backlog (ctx.pacing, set per page) and only when a duty is configured.
export async function pace(ctx, busyMs) {
  const duty = dutyOf(ctx);
  return ctx.pacing && duty
    ? pause(ctx, Math.round(busyMs * (1 / duty - 1)))
    : 0;
}

// Commits the express candidates (mail that needs a turn, found beyond the page), each one paced.
export async function drainExpress(ctx, apply) {
  let pacedMs = 0;
  for (let mail = takeExpress(ctx); mail; mail = takeExpress(ctx)) {
    const started = Date.now();
    // Not counted toward the poison limit (the page counts its own tries); a mail held too long parks like any.
    await applyOrPark(ctx, mail, (c, m) => apply(c, m, { express: true }));
    pacedMs += await pace(ctx, Date.now() - started);
    if (ctx.signal?.aborted) break;
  }
  return pacedMs;
}
