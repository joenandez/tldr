// What `agent events append|follow` and `agent interrupt` share: the op names, the session tuple on the wire,
// which failures mean "the connection died", the one daemon refusal worth rewording, and the reconnect backoff.

import { AgentCommandError } from "./agent_commands.mjs";

export const APPEND = "conversation.events.append";
export const SUBSCRIBE = "conversation.events.subscribe";

export {
  BACKOFF_MAX_MS,
  BACKOFF_START_MS,
  isDisconnect,
  nextBackoff,
} from "./daemon_disconnect.mjs";

// Append gives up on one event after RECONNECT_BUDGET_MS and moves on; follow retries forever.
export const RECONNECT_BUDGET_MS = 30_000;

export const tupleOf = (session) =>
  session
    ? {
        principal_id: session.principal_id,
        endpoint_id: session.endpoint_id,
        process_generation: session.process_generation,
      }
    : {};

/** A daemon that predates the ops answers "unknown operation": say what to do. Any other error passes through. */
export function refusal(error) {
  if (/unknown operation: conversation\.events\./.test(error?.message ?? ""))
    return new AgentCommandError(
      "daemon_too_old",
      "the running daemon predates conversation events; restart it on the current build",
      { details: { daemon_message: error.message } },
    );
  return error;
}

export const errorLine = (error) => ({
  error: {
    code: error?.code ?? "error",
    message: error?.message ?? String(error),
  },
});

/** Resolves after `ms`, or at once when `signal` aborts; leaves no listener behind either way. */
export const defaultSleep = (ms, signal) =>
  new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
