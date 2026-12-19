// `agent events follow --thread <id> [--after <seq>] [--operator]`: every event of a conversation as one NDJSON
// line, replay first, then live frames. A seq is printed once, whatever replays or reconnects happen.
//
// One rule: `state.last` (the last printed seq) is the only cursor. Whatever ends a connection (a daemon restart, or
// our own reader falling behind) ends in the same place: a new connection that subscribes once, after `state.last`.

import {
  BACKOFF_START_MS,
  isDisconnect,
  nextBackoff,
} from "./agent_events_wire.mjs";
import { STALLED, catchUp, closeLink, openLink } from "./agent_events_link.mjs";

async function backOff({ io, state }, delay, error) {
  io.log({
    event: "agent_events.reconnect",
    params: {
      verb: "follow",
      after_seq: state.last,
      delay_ms: delay,
      code: error?.code,
    },
    status: "retrying",
  });
  await io.sleep(delay, io.signal);
  return nextBackoff(delay);
}

async function followLoop(ctx) {
  const { io, state } = ctx;
  let delay = BACKOFF_START_MS;
  let connectedOnce = false;
  while (!io.signal.aborted) {
    let ended;
    try {
      state.link = null;
      state.link = await openLink(ctx);
      connectedOnce = true;
      if (io.signal.aborted) return;
      const linked = { ...ctx, link: state.link };
      await catchUp(linked);
      delay = BACKOFF_START_MS;
      ended = await state.link.over;
    } catch (error) {
      ended = error;
    } finally {
      await closeLink(state.link);
    }
    if (ended === STALLED) await io.drained();
    // The first connection failing is the caller's problem (no daemon, bad credentials); later ones are a restart.
    else if (ended && (!isDisconnect(ended) || !connectedOnce)) throw ended;
    else if (ended) delay = await backOff(ctx, delay, ended);
  }
}

/** `agent events follow`: replay after the cursor, then live frames; reconnects until `io.signal` aborts. */
export async function runEventsFollow(command, io) {
  const state = { last: command.after ?? 0, link: null };
  const stopped = new Promise((resolve) => {
    if (io.signal.aborted) resolve();
    else io.signal.addEventListener("abort", resolve, { once: true });
  });
  const loop = followLoop({ command, io, state });
  loop.catch(() => {}); // after a stop the loop's own failure (its client closed under it) is not news
  await Promise.race([loop, stopped]);
  await closeLink(state.link); // a connection still opening is closed by the loop as soon as it opens
  return { streamed: true };
}
