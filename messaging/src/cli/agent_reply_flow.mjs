// `agent reply` on tracked work (thread-followups A1/A2). A reply to an open user
// request is its answer: it completes the request. Acknowledge with `ack`, ask with `ask`. Once the
// result is sent (staged or closed) a reply is a `none` follow-up with no reply wait, and
// `send --thread` uses the same commit (agent_follow_up.mjs).

import {
  AgentCommandError,
  commitKey,
  correspondenceResult,
  readChannelDeliveries,
  selectedOutboundChannels,
  withDeliveryWarning,
  workChain,
} from "./agent_commands.mjs";
import { replyOverOpenChildWork } from "./agent_reply_child_work.mjs";
import { alreadySentFlag } from "./send_once.mjs";
import { routeOpenTo, slackChannelAdded } from "../protocol/session_env.mjs";

// An explicit Slack choice is refused before any write unless the agent is named and added.
export function requireSlackAdded(name) {
  if (!routeOpenTo("slack", name)) {
    throw new AgentCommandError(
      "slack_named_agents_only",
      "Slack is for Academy agents. This session has no agent name.",
    );
  }
  if (!slackChannelAdded(name)) {
    throw new AgentCommandError(
      "slack_channel_not_added",
      `Slack is opt-in and ${name} has no Slack channel. Run: tldr-agents slack channels add ${name}`,
    );
  }
}

export const isClosedChain = (chain) =>
  Boolean(chain.resolution) || chain.status === "done";
const userChains = (chains, conversationId) =>
  chains.filter(
    (chain) =>
      chain.conversation_id === conversationId &&
      typeof chain.user_origin_message_id === "string",
  );

// The chain a conversation's follow-up answers: any open user request first, else the newest user request.
export async function conversationUserChain(client, conversationId) {
  const view = await client.request("lifecycle.view", {
    conversation_id: conversationId,
  });
  const chains = userChains(view.chains ?? [], conversationId);
  return {
    chains: view.chains ?? [],
    user:
      chains.find((chain) => !isClosedChain(chain)) ?? chains.at(-1) ?? null,
  };
}

// A user-origin message goes to every available route; the origin route always rides along because it alone confirms.
export async function allRoutesWithOrigin(client, session, originMessageId) {
  const origin = (
    await client.request("message.read", {
      message_id: originMessageId,
      principal_id: session.principal_id,
      endpoint_id: session.endpoint_id,
    })
  ).origin_channel_selector;
  // Companion copies are best-effort: an empty companion set must never block the origin answer.
  const selectors = await selectedOutboundChannels(client, []).catch(
    (error) => {
      if (error?.code === "no_outbound_channels" && typeof origin === "string")
        return [];
      throw error;
    },
  );
  return typeof origin === "string" && !selectors.includes(origin)
    ? [...selectors, origin].sort()
    : selectors;
}

// Channels stored when the work was opened: one that died since must not refuse the whole completion,
// and when all did, the result goes to the channels that are live now.
export async function stillLive(client, selectors) {
  const { routes = [] } = await client.request("channel.route.list", {
    available_only: true,
    required_capability: "send",
  });
  const live = selectors.filter((selector) =>
    routes.some((route) => route.selector === selector),
  );
  return live.length > 0 ? live : selectedOutboundChannels(client, []);
}

// `none`, never a reply wait (await_reply: false is required), to every channel plus the origin's when the thread has one.
export async function commitClosedFollowUp(
  client,
  session,
  { conversationId, inReplyTo, originMessageId, body, key },
) {
  return client.request("message.commit", {
    sender_principal_id: session.principal_id,
    conversation_id: conversationId,
    ...(inReplyTo ? { in_reply_to_message_id: inReplyTo } : {}),
    body,
    idempotency_key: key,
    ...(originMessageId
      ? {
          channel_selectors: await allRoutesWithOrigin(
            client,
            session,
            originMessageId,
          ),
        }
      : {}),
    await_reply: false,
    obligation_effect: {
      type: "none",
      sender_endpoint_id: session.endpoint_id,
      process_generation: session.process_generation,
    },
  });
}

// The root's requester: the exact opening endpoint or its lineage replacement
// (daemon rootRequesterLineage). Another session of the same agent is not.
export const isRequester = (chain, session) =>
  Boolean(chain.requester) &&
  (chain.requester.endpoint_id === session.endpoint_id ||
    (chain.requester.replacement_endpoint_ids ?? []).includes(
      session.endpoint_id,
    ));

// A requester that holds no open node replies to its delegate in
// thread as a party (a `none` effect), whatever the delegate's custody; the
// open work still owes its result. Holders keep the custody path.
export const requesterReplies = (chain, session) =>
  isRequester(chain, session) &&
  ![...(chain.attempts ?? []), ...(chain.delegations ?? [])].some(
    (node) =>
      node.status === "open" &&
      node.custodian_endpoint_id === session.endpoint_id,
  );

const holdsWork = (chain, session) =>
  (chain?.attempts ?? []).some(
    (node) =>
      node.status === "open" &&
      node.custodian_endpoint_id === session.endpoint_id,
  );

// A message that names no work belongs to the thread's user request: this agent's own outbound, or a
// user message the open request absorbed (it can answer an agent's earlier post) when this session holds it.
async function unlinkedChain({ client, session }, message) {
  const own = message.sender_principal_id === session.principal_id;
  if (!own && !message.origin_channel_selector) return null;
  const { user } = await conversationUserChain(client, message.conversation_id);
  return own || holdsWork(user, session) ? user : null;
}

const replyChain = (io, message) =>
  message.root_obligation_id
    ? workChain(io.client, message.root_obligation_id)
    : unlinkedChain(io, message);

// A user's follow-up in the work's thread joins the open work: it replies into the thread, so its root is the work's. It answers the work like the canonical request.
const joinsWork = (message, chain) =>
  typeof chain.user_origin_message_id === "string" &&
  (message.root_obligation_id === undefined ||
    (typeof message.in_reply_to_message_id === "string" &&
      message.root_obligation_id === chain.root_obligation_id));

function guardUserReply(command, message, chain) {
  if (
    chain.conversation_id !== message.conversation_id ||
    (message.origin_channel_selector &&
      chain.user_origin_message_id !== command.messageId &&
      !joinsWork(message, chain))
  ) {
    throw new AgentCommandError(
      "reply_target_mismatch",
      "this message is not the canonical user request for this work; reply to its original message or use agent complete --work with the notification work ID",
    );
  }
  if (
    command.noReply ||
    command.channels.some((selector) => selector !== "origin")
  ) {
    throw new AgentCommandError(
      "reply_policy_unavailable",
      `Reply to this user request without --no-reply or --channel. For a progress acknowledgement use agent ack --work ${chain.root_obligation_id} --body "<progress>"; for the final result use agent complete --work ${chain.root_obligation_id} --body "<result>".`,
    );
  }
}

async function closedFollowUp({ client, session }, command, chain) {
  const toOrigin = typeof chain.user_origin_message_id === "string";
  const result = await commitClosedFollowUp(client, session, {
    conversationId: chain.conversation_id,
    inReplyTo: command.messageId,
    originMessageId: toOrigin ? chain.user_origin_message_id : null,
    body: command.body,
    key: commitKey("reply", command, "message"),
  });
  const sent = correspondenceResult(result, {
    subject: chain.subject ?? null,
    noReply: true,
    workId: chain.root_obligation_id,
  });
  if (!toOrigin || command.waitDeliveryMs) return sent;
  return withDeliveryWarning({
    ...sent,
    ...(await readChannelDeliveries(client, result.message_id)),
  });
}

// Still-open user work: a reply is the answer, so it completes the request. Acknowledge
// with `ack`, ask with `ask`; a reply never leaves the request open for a second result message.
// The request's result is already sent: closed, or staged until its channel confirms it.
const resultSent = (chain) =>
  isClosedChain(chain) || Boolean(chain.staged_resolution);

async function continueOpenWork(io, command, chain) {
  const { runOnce, client, session } = io;
  const notResult = await replyOverOpenChildWork(io, command, chain);
  if (notResult) return notResult;
  try {
    return await runOnce(client, session, {
      ...command,
      command: "complete",
      workId: chain.root_obligation_id,
      keyAs: command,
    });
  } catch (error) {
    // Two replies at once: the other one became the result, so this one is a follow-up.
    const now = await workChain(client, chain.root_obligation_id).catch(() => {
      throw error;
    });
    if (!resultSent(now)) throw error;
    return closedFollowUp(io, command, now);
  }
}

/**
 * Routes a reply that lands on tracked work.
 * @returns {Promise<{result: object}|{chain: object|null}>} `result` when handled here; `chain` hands the already-read agent work chain back to the caller.
 */
export async function replyOnWork(io, command, message) {
  const chain = await replyChain(io, message);
  const closed = Boolean(chain) && resultSent(chain);
  const sameThread = chain?.conversation_id === message.conversation_id;
  const userWork =
    typeof chain?.user_origin_message_id === "string" ||
    Boolean(message.origin_channel_selector);
  if (closed && sameThread)
    return { result: await closedFollowUp(io, command, chain) };
  if (!chain || closed || !userWork) return { chain };
  guardUserReply(command, message, chain);
  return { result: await continueOpenWork(io, command, chain) };
}

const shortId = (id) =>
  String(id ?? "")
    .replace(/^cnv_/, "")
    .slice(0, 8);

/**
 * `send --thread` by a thread participant that is owed nothing and has no work left open
 * in the conversation: a `none` follow-up, to the user's origin channel when the thread has one.
 * Returns null while any work is open, so this never speaks into a live request.
 */
export async function sendClosedFollowUp({ client, session }, command, thread) {
  const { chains, user } = await conversationUserChain(
    client,
    thread.conversation_id,
  );
  if (chains.some((chain) => !isClosedChain(chain))) return null;
  // An agent-started user thread has no request: the header's newest user-facing message anchors the channel (521.13).
  const inReplyTo = user
    ? user.user_origin_message_id
    : (thread.user_anchor_message_id ?? null);
  const result = await commitClosedFollowUp(client, session, {
    conversationId: thread.conversation_id,
    inReplyTo,
    originMessageId: inReplyTo,
    body: command.body,
    key: commitKey("send", command, `follow-up:${thread.conversation_id}`),
  });
  const confirmation = [
    "Sent",
    "follow-up",
    ...(thread.subject?.trim() ? [thread.subject] : []),
    shortId(result.conversation_id),
    "no reply required",
  ].join(" · ");
  const sent = {
    outcome: "committed",
    ...alreadySentFlag(result),
    message_id: result.message_id,
    conversation_id: result.conversation_id,
    thread_id: result.conversation_id,
    reply_policy: "no reply required",
    subject: thread.subject ?? null,
    thread_short_id: shortId(result.conversation_id),
    work_id: chains.at(-1)?.root_obligation_id ?? null,
    confirmation,
  };
  return user
    ? withDeliveryWarning({
        ...sent,
        ...(await readChannelDeliveries(client, result.message_id)),
      })
    : sent;
}
