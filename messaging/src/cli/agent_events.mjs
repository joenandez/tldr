// Conversation events from the CLI (tldr-21; contract: .spectre/features/conversation-events/contract.md):
//   agent events append --thread <id>              agent_events_append.mjs
//   agent events follow --thread <id> [--after n]  agent_events_follow.mjs
//   agent interrupt --thread <id> --operator       here: append interrupt_requested with no session
// The client is injected (`openClient(onEvent)`), so the loops are tested over a fake and run over the real socket.

import os from "node:os";
import readline from "node:readline";

import { runEventsAppend } from "./agent_events_append.mjs";
import { runEventsFollow } from "./agent_events_follow.mjs";
import { APPEND, defaultSleep, refusal } from "./agent_events_wire.mjs";

export { runEventsAppend, runEventsFollow };

// Follow stops reading the daemon when its own reader is this far behind, and resumes from the cursor once it drains.
export const STDOUT_MAX_BUFFER = 1024 * 1024;

/** Writes one line to `stream`; false once more than STDOUT_MAX_BUFFER is waiting to be read. */
export const lineWriter = (stream) => (line) => {
  stream.write(`${JSON.stringify(line)}\n`);
  return stream.writableLength <= STDOUT_MAX_BUFFER;
};

// How long a stopped follow waits for its reader to take the lines already written.
export const STOP_FLUSH_MS = 2_000;

/** True once everything written to `stream` reached its reader; false on a write error or after `ms`. */
export const flushed = (stream, ms) =>
  new Promise((resolve) => {
    if (stream.errored || stream.destroyed) {
      resolve(false);
      return;
    }
    const timer = setTimeout(() => resolve(false), ms);
    stream.write("", (error) => {
      clearTimeout(timer);
      resolve(!error);
    });
  });

const drained = (stream) =>
  new Promise((resolve) => {
    if (!stream.writableNeedDrain) resolve();
    else stream.once("drain", resolve);
  });

const shortId = (id) =>
  String(id ?? "")
    .replace(/^cnv_/, "")
    .slice(0, 8);

/** `agent interrupt --operator`: appends `interrupt_requested` with no session tuple. */
export async function operatorInterrupt(client, command) {
  const operator = os.userInfo().username;
  const result = await client
    .request(APPEND, {
      conversation_id: command.thread,
      type: "interrupt_requested",
      payload: {},
    })
    .catch((error) => {
      throw refusal(error);
    });
  const { event } = result;
  return {
    outcome: "committed",
    thread_id: event.conversation_id,
    seq: event.seq,
    event,
    operator,
    confirmation: [
      "Interrupt requested",
      shortId(event.conversation_id),
      `seq ${event.seq}`,
      `operator ${operator}`,
    ].join(" · "),
  };
}

const debugLog = (fields) => {
  if (process.env.TIGHTBEAM_HOOK_DEBUG)
    process.stderr.write(
      `${JSON.stringify({ component: "tightbeam-agent", ...fields })}\n`,
    );
};

/**
 * Runs `events append|follow` over the process's stdin/stdout. `session` is null for `follow --operator`.
 * SIGINT and SIGTERM end follow normally (exit 0).
 */
export async function runEventsVerb(
  command,
  { session = null, openClient, ...overrides },
) {
  const controller = new AbortController();
  const stop = () => controller.abort();
  const io = {
    session,
    openClient,
    write: lineWriter(process.stdout),
    drained: () => drained(process.stdout),
    sleep: defaultSleep,
    log: debugLog,
    exit: (code) => process.exit(code),
    signal: controller.signal,
    ...overrides,
  };
  if (command.sub === "append")
    return runEventsAppend(command, {
      lines: readline.createInterface({
        input: process.stdin,
        crlfDelay: Infinity,
      }),
      ...io,
    });
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  process.stdout.once("error", stop); // the reader of our stdout is gone
  try {
    const result = await runEventsFollow(command, io);
    // Stopped: a reader that never drains us, or a handshake still pending, must not hold the process open. Lines
    // already written get STOP_FLUSH_MS to reach the reader; cutting one short is exit 1, never a quiet 0.
    if (controller.signal.aborted)
      io.exit((await flushed(process.stdout, STOP_FLUSH_MS)) ? 0 : 1);
    return result;
  } finally {
    process.removeListener("SIGINT", stop);
    process.removeListener("SIGTERM", stop);
  }
}
