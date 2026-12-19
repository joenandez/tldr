// One connection of `agent events follow`: one subscribe after the cursor (paged while `more`), then pushed frames.
// It never subscribes again once live, so replay and pushes cannot overlap: the daemon pushes nothing before the
// last page, and everything after it.

import { SUBSCRIBE, refusal, tupleOf } from "./agent_events_wire.mjs";

export const STALLED = Symbol("our reader is behind");

// `over` resolves once, with why the connection is finished: STALLED, or a connection_closed error.
export async function openLink({ io, state }) {
  const link = { live: false, held: [], closed: false, client: null };
  link.over = new Promise((resolve) => {
    link.end = resolve;
  });
  link.client = await io.openClient((name, frame) => {
    if (name !== "conversation.event" || link.closed) return;
    if (link.live) print({ io, state, link }, frame);
    else link.held.push(frame); // read in the same chunk as the last page, whose reply is not handled yet
  });
  link.client.whenClosed?.then(() =>
    link.end(
      Object.assign(new Error("the Tightbeam daemon closed the connection"), {
        code: "connection_closed",
      }),
    ),
  );
  return link;
}

export async function closeLink(link) {
  if (!link || link.closed) return;
  link.closed = true;
  await link.client.close().catch(() => {});
}

// Once our reader is too far behind, print nothing more: the cursor stays put and the replay brings the rest back.
function print({ io, state, link }, event) {
  if (link.stalled || event.seq <= state.last) return;
  state.last = event.seq;
  if (io.write(event) !== false) return;
  link.stalled = true;
  link.end(STALLED);
}

async function subscribeAfter({ command, io, link }, after) {
  try {
    return await link.client.request(SUBSCRIBE, {
      conversation_id: command.thread,
      after_seq: after,
      ...tupleOf(io.session),
    });
  } catch (error) {
    throw refusal(error);
  }
}

// One page after the cursor. `again`: ask for the next page; `live`: the daemon subscribed this connection.
async function printPage(ctx) {
  const { io, state, link } = ctx;
  const after = state.last;
  const reply = await subscribeAfter(ctx, after);
  if (io.signal.aborted) return { again: false, live: true };
  if (reply.head_seq < after) {
    // The cursor came from another state root.
    io.log({
      event: "agent_events.cursor_reset",
      params: { after_seq: after, head_seq: reply.head_seq },
      status: "warn",
    });
    state.last = 0;
    return { again: true };
  }
  for (const event of reply.events) print(ctx, event);
  return { again: reply.more && !link.stalled, live: reply.subscribed };
}

/** Prints what is past the cursor, page by page, then goes live. */
export async function catchUp(ctx) {
  const { io, link } = ctx;
  let page;
  do page = await printPage(ctx);
  while (page.again);
  if (io.signal.aborted || link.stalled) return;
  if (!page.live)
    throw Object.assign(
      new Error("the daemon answered the last page without subscribing"),
      { code: "subscribe_not_live" },
    );
  for (const frame of link.held.splice(0)) print(ctx, frame);
  link.live = true;
}
