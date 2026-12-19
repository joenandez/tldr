// `agent events append --thread <id>`: NDJSON {type,payload} lines on stdin, one {seq} or {error} line out for each.

import { randomUUID } from "node:crypto";

import {
  APPEND,
  RECONNECT_BUDGET_MS,
  BACKOFF_START_MS,
  errorLine,
  isDisconnect,
  nextBackoff,
  refusal,
  tupleOf,
} from "./agent_events_wire.mjs";

const isPlain = (value) =>
  typeof value === "object" && value !== null && !Array.isArray(value);

function parseLine(line) {
  let value;
  try {
    value = JSON.parse(line);
  } catch {
    return {
      error: {
        code: "malformed_request",
        message: "the line is not valid JSON",
      },
    };
  }
  if (
    !isPlain(value) ||
    typeof value.type !== "string" ||
    !isPlain(value.payload)
  )
    return {
      error: {
        code: "malformed_request",
        message: 'a line is {"type": string, "payload": object}',
      },
    };
  return {
    event: {
      type: value.type,
      payload: value.payload,
      appendId: randomUUID(),
    },
  };
}

// Reopens the connection, backing off while the daemon is down; throws the last error once the budget is spent.
async function reconnect({ link, io }) {
  let waited = 0;
  let delay = BACKOFF_START_MS;
  for (;;) {
    try {
      link.client = await io.openClient();
      return;
    } catch (error) {
      if (!isDisconnect(error) || waited + delay > RECONNECT_BUDGET_MS)
        throw error;
      io.log({
        event: "agent_events.reconnect",
        params: { verb: "append", delay_ms: delay },
        status: "retrying",
      });
      await io.sleep(delay, io.signal);
      waited += delay;
      delay = nextBackoff(delay);
    }
  }
}

async function attemptAppend(ctx, event) {
  const { command, io, link } = ctx;
  if (!link.client) await reconnect(ctx);
  try {
    const { event: stored } = await link.client.request(APPEND, {
      conversation_id: command.thread,
      type: event.type,
      payload: event.payload,
      append_id: event.appendId,
      ...tupleOf(io.session),
    });
    return { line: { seq: stored.seq } };
  } catch (error) {
    if (isDisconnect(error)) {
      await link.client.close().catch(() => {});
      link.client = null;
    }
    throw error;
  }
}

const lostLine = errorLine({
  code: "connection_closed",
  message:
    "the daemon connection was lost twice; the event may or may not have been stored",
});

async function tryAppend(ctx, event) {
  try {
    return await attemptAppend(ctx, event);
  } catch (error) {
    const lost = isDisconnect(error) && error.code === "connection_closed";
    return {
      line: lost ? lostLine : errorLine(refusal(error)),
      retry: isDisconnect(error),
    };
  }
}

// One event: a disconnect reconnects and retries once (append_id makes the
// daemon return the stored event if only the first ack was lost).
async function appendOne(ctx, event) {
  let outcome = await tryAppend(ctx, event);
  if (outcome.retry) {
    ctx.io.log({
      event: "agent_events.append_retry",
      params: { type: event.type },
      status: "retrying",
    });
    outcome = await tryAppend(ctx, event);
  }
  return outcome.line;
}

/** `agent events append`: one ack or error line per stdin line; returns when stdin closes. */
export async function runEventsAppend(command, io) {
  // Take the iterator before the connect: a readline interface drops the lines nobody was iterating yet.
  const iterator = io.lines[Symbol.asyncIterator]();
  const ctx = { command, io, link: { client: await io.openClient() } };
  try {
    for await (const line of { [Symbol.asyncIterator]: () => iterator }) {
      if (line.trim().length === 0) continue;
      const parsed = parseLine(line);
      io.write(parsed.error ? parsed : await appendOne(ctx, parsed.event));
    }
  } finally {
    await ctx.link.client?.close();
  }
  return { streamed: true };
}
