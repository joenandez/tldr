// Send once (ac-jfv.326), the CLI side. A message key is `agent:<verb>:<content>:<attempt>`
// (commitKey): content digests the command as typed (`--at` as typed, not its resolved time), so a
// retry in a new tool call (a killed client, a masked success, a blind resend) matches it, and the
// daemon returns the first message instead of posting again (daemon/send_once.mjs). A send asks
// before its first write (its conversation, or a new: placeholder after its local checks), so a
// retry stores nothing. `request` keeps no content part: it opens tracked work, and only its
// explicit `--action-id` replays it (ac-3d5.95); without one every request is new.

import { createHash } from "node:crypto";
import { commitKey } from "./agent_commands.mjs";
import { tightbeamCommandHint } from "./package_context.mjs";

/** The content part of a commit key. */
export const sendOnceContent = (command, stage, invocation) =>
  createHash("sha256")
    .update(JSON.stringify({ command, stage, invocation }))
    .digest("hex")
    .slice(0, 32);

// An exact-key replay (same action id) is a repeat too: nothing new was sent.
export const alreadySentFlag = (result) =>
  result.already_sent || result.idempotent_replay ? { already_sent: true } : {};

// Unwinds a resolution (address, placeholder, conversation) back to runAgentCommand.
class AlreadySent extends Error {
  constructor(result) {
    super("already sent");
    this.result = result;
  }
}

// Every verb whose message key carries a content part (commitKey); `request` has none.
const SEND_ONCE_VERBS = new Set([
  "send",
  "reply",
  "update",
  "complete",
  "cancel",
  "ack",
  "accept",
  "decline",
  "delegate",
]);

const olderDaemon = (error) =>
  ["unknown_operation", "unsupported_operation"].includes(error?.code) ||
  /unknown operation: message\.send_once/.test(error?.message ?? "");

// A daemon from before send once has no lookup: the commit goes ahead unchecked.
const lookup = (client, session, command) =>
  client
    .request("message.send_once", {
      sender_principal_id: session.principal_id,
      idempotency_key: commitKey(command.command, command, "message"),
    })
    .catch((error) => {
      if (olderDaemon(error)) return null;
      throw error;
    });

/** The earlier message this exact command committed in the window, or null. */
async function earlierSend(client, session, command) {
  // `request` has no content part; `send --thread` keys by its follow-up stage.
  const found =
    SEND_ONCE_VERBS.has(command?.command) && !command.thread
      ? await lookup(client, session, command)
      : null;
  return found?.already_sent
    ? {
        outcome: "committed",
        message_id: found.message_id,
        conversation_id: found.conversation_id,
        thread_id: found.conversation_id,
        already_sent: true,
        ...(found.same_attempt ? { same_attempt: true } : {}),
      }
    : null;
}

/** Before a command's first write (a conversation, a new: placeholder): throws AlreadySent when it already committed. */
// shortcut: two racing first attempts both pass this read and may each create a conversation or a new:
// placeholder; the daemon's commit check still stores one message, the loser's empty rows remain. Upgrade
// if empty conversations show up in listings.
export async function assertNotSent(client, session, command) {
  const earlier = await earlierSend(client, session, command);
  if (earlier) throw new AlreadySent(earlier);
}

/**
 * The command's result, or the earlier message's when it was already sent. A retry the CLI refuses because its
 * first copy changed the work (closed, acked, accepted) reports that copy too, so no one resends it as another verb.
 */
export const unlessSent = (running, { client, session, command }) =>
  running.catch(async (error) => {
    if (error instanceof AlreadySent) return error.result;
    const earlier = await earlierSend(client, session, command).catch(
      () => null,
    );
    if (earlier && !earlier.same_attempt) return earlier; // its own commit then a later failure: the error stands
    throw error;
  });

/** The command already committed: say so in one line, with the original message id, and stop. */
export function alreadySent(result) {
  return {
    ...result,
    outcome: "already_sent",
    confirmation: `Already sent · ${result.message_id} · this exact command committed in the last 15 min; nothing new was sent`,
    guidance: "Do not resend. To send a new message, change the body.",
    next_action: `${tightbeamCommandHint()} agent status --message ${result.message_id}`,
  };
}
