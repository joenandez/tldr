// user_reply.hops: ONE daemon log event per user channel message, when its first real
// reply is posted, so a report can show p50/p90 per hop split by warm tag.
//
// One boundary for every runtime: delivery.complete{delivered} on a channel-route delivery. The
// reply's runtime never matters here; the agent's endpoint row only names it in the event. Facts
// come from rows the daemon already keeps, never from new copies:
//   sent       messages.metadata provider_received_at (Slack ts, email received time)
//   committed  the user message's created_at
//   woke       the resumer's claim on a resume request for the message (it spawned a process)
//   seen       deliveries.read_at (a hook shown, receive, push or ack), earliest on the message
//   acked      deliveries.acknowledged_at (informational: inside the model hop)
//   reply      the reply message's created_at; posted: the route delivery's updated_at
// "First real reply" is busy_line.mjs answeringReplySql: a later agent message from the addressed
// agent, not a notice, posted on one of the user's channel routes in the same conversation. First by
// post time: once any such delivery is `delivered`, no later one emits for that user message.
// Definitions mirror the offline first_reply.py report (hops, R8 read rule) so numbers match.
//
// A user message older than FIRST_REPLY_WINDOW_MS at the reply is not credited to it (a "thanks" nobody
// answered); wake claims count only if they launched a process; any negative hop is null.
//
// first_tool is always null: PreToolUse/PostToolUse are zero-IPC shell hooks by design
// (messaging/hooks/pre-tool-use), so nothing tells the daemon when the agent's first tool call ran.

export const HOP_EVENT = "user_reply.hops";
// held and spare are reserved for Project 2; nothing emits them yet, the report already splits on them.
export const WARM_TAGS = Object.freeze(["cold", "live", "held", "spare"]);
// A user message older than this at the reply is not its question: real first replies run p90 ~7 min,
// so a day keeps every slow real reply and drops the never-answered "thanks" and a deploy's backlog.
export const FIRST_REPLY_WINDOW_MS = 24 * 3600 * 1000;
// A read this close before the reply is the reply's own read (the body shown mid-session), not the
// moment the agent got the message: its wait counts as the model hop.
const READ_AT_REPLY_MS = 1000;
// Elapsed ms, or null when either end is unknown or the order is impossible (clock skew, a read after the reply).
const ms = (a, b) => {
  const elapsed = Date.parse(b) - Date.parse(a); // NaN when either end is missing or unparseable
  return elapsed >= 0 ? elapsed : null;
};

// Pure hop math over ISO timestamps (null when unknown or negative).
export function hopsFromFacts({
  sentAt: rawSentAt,
  committedAt,
  wokeAt,
  readAt,
  ackedAt,
  replyAt,
  postedAt,
  wakeRetried = false,
}) {
  // A provider send time later than the commit is skew: unusable, not clamped (busy_line clamps to protect a deadline; this is a latency).
  const sentAt = ms(rawSentAt, committedAt) === null ? null : rawSentAt;
  const gap = ms(readAt, replyAt);
  const readByReply = gap !== null && gap < READ_AT_REPLY_MS;
  const seenAt = readByReply ? (wokeAt ?? committedAt) : readAt;
  const hops = {
    intake: ms(sentAt, committedAt),
    wake: wokeAt ? ms(committedAt, wokeAt) : null,
    seen: ms(wokeAt ?? committedAt, seenAt),
    model: ms(seenAt, replyAt),
    post: ms(replyAt, postedAt),
  };
  const missing = Object.keys(hops).filter(
    (h) => hops[h] === null && !(h === "wake" && !wokeAt),
  );
  return {
    warm: wokeAt ? "cold" : "live",
    sent_at: sentAt,
    committed_at: committedAt,
    woke_at: wokeAt ?? null,
    seen_at: seenAt ?? null,
    acked_at: ackedAt ?? null,
    first_tool_at: null,
    reply_at: replyAt,
    posted_at: postedAt,
    intake_ms: hops.intake,
    wake_ms: hops.wake,
    seen_ms: hops.seen,
    model_ms: hops.model,
    post_ms: hops.post,
    ack_ms: ms(seenAt, ackedAt),
    first_tool_ms: null,
    total_ms: ms(sentAt ?? committedAt, postedAt),
    read_by_reply: readByReply,
    wake_retried: wakeRetried,
    missing,
    status: missing.length ? "partial" : "ok",
  };
}

const channelFamily = (selector) =>
  typeof selector === "string" && selector.startsWith("subspace")
    ? "subspace"
    : selector;

// The just-posted reply: an agent message, not a notice, on a user channel route.
const REPLY_SQL = `
  SELECT r.id AS reply_id, r.conversation_id, r.created_at AS reply_at, r.sender_principal_id AS agent_principal_id,
         rd.updated_at AS posted_at, cr.principal_id AS user_principal_id, cr.selector AS reply_channel
    FROM deliveries rd
    JOIN messages r ON r.id = rd.message_id
    JOIN channel_routes cr ON cr.id = rd.channel_route_id
   WHERE rd.id = ? AND rd.state = 'delivered' AND r.origin = 'agent' AND json_extract(r.metadata, '$.notice') IS NULL`;
// The user's channel messages this reply may answer: same conversation, within the window.
// shortcut: replies posted in a new (agent-started) conversation are not measured; upgrade if the weekly report shows many messages with no event.
const CANDIDATES_SQL = `
  SELECT m.id, m.created_at, json_extract(m.metadata, '$.provider_metadata.provider_received_at') AS sent_at, mr.selector AS channel
    FROM messages m
    JOIN channel_routes mr ON mr.id = m.origin_channel_route_id
   WHERE m.conversation_id = ? AND m.origin = 'inbound' AND m.origin_channel_route_id IS NOT NULL
     AND m.sender_principal_id = ? AND m.created_at >= ? AND m.created_at <= ?
   ORDER BY m.created_at, m.id`;
// Exactly-once guard, part 1: another posted answer in the same conversation (this reply on another route included).
const ANSWERED_HERE_SQL = `
  SELECT 1 FROM messages r2
    JOIN deliveries rd2 ON rd2.message_id = r2.id AND rd2.state = 'delivered' AND rd2.id <> ?
    JOIN channel_routes cr2 ON cr2.id = rd2.channel_route_id AND cr2.principal_id = ?
   WHERE r2.conversation_id = ? AND r2.origin = 'agent' AND r2.created_at >= ?
     AND r2.sender_principal_id = ? AND json_extract(r2.metadata, '$.notice') IS NULL
   LIMIT 1`;
// Part 2: busy_line's ANSWER_CONVERSATION_SQL branch: an answer posted in a conversation the agent started itself
// (no user message before it) answers this message too, so a later reply in its own thread is not its first.
// CROSS JOIN keeps the walk starting from the agent's recent messages: left to itself the planner scans deliveries.
const ANSWERED_ELSEWHERE_SQL = `
  SELECT 1 FROM messages r2
    CROSS JOIN deliveries rd2 ON rd2.message_id = r2.id AND rd2.state = 'delivered'
    JOIN channel_routes cr2 ON cr2.id = rd2.channel_route_id AND cr2.principal_id = ?
   WHERE r2.origin = 'agent' AND r2.created_at >= ? AND r2.conversation_id <> ?
     AND r2.sender_principal_id = ? AND json_extract(r2.metadata, '$.notice') IS NULL
     AND NOT EXISTS (SELECT 1 FROM messages i WHERE i.conversation_id = r2.conversation_id AND i.origin = 'inbound' AND i.created_at < r2.created_at)
   LIMIT 1`;
// The user message's copies to the answering agent's endpoints only (a peer's copy says nothing about it).
const ENDPOINTS_SQL = `
  SELECT d.endpoint_id, d.read_at, d.acknowledged_at, e.runtime,
         COALESCE(e.academy_agent_name, p.display_name, p.external_principal_ref, e.principal_id) AS agent
    FROM deliveries d
    JOIN endpoints e ON e.id = d.endpoint_id AND e.principal_id = ?
    LEFT JOIN principals p ON p.id = e.principal_id
   WHERE d.message_id = ? AND d.channel_route_id IS NULL
   ORDER BY d.created_at, d.rowid`;
// Wake claims on the answering endpoints inside [message commit, reply commit], plus a launch claimed earlier that was still
// launching (not released, lease running) when the message arrived: the process it waited on. The resumer keys one request per
// endpoint to its oldest eligible delivery, which may be a peer message, so the request's own message_id is no key.
const WAKE_SQL = `
  SELECT c.outcome, c.state, MIN(c.claimed_at) AS first_at
    FROM resume_requests rr
    JOIN claims c ON c.resource_type = 'resume_request' AND c.resource_id = rr.id
   WHERE rr.endpoint_id IN (SELECT value FROM json_each(?)) AND c.claimed_at <= ?
     AND (c.claimed_at >= ? OR (COALESCE(c.released_at, c.lease_expires_at) > ? AND (c.outcome = 'completed' OR c.outcome IS NULL)))
   GROUP BY c.outcome, c.state`;

// A claim that launched a process: completed, or still in flight (no outcome yet). backoff, takeover_backoff,
// limit_backoff, hosted_backoff, handoff_moved, failed and expired claims did not.
const launched = (c) =>
  c.outcome === "completed" || (c.outcome === null && c.state === "claimed");

function wakeFacts(db, endpointIds, { from, to }) {
  const claims = db
    .prepare(WAKE_SQL)
    .all(JSON.stringify(endpointIds), to, from, from);
  const first =
    claims
      .filter(launched)
      .map((c) => c.first_at)
      .sort()[0] ?? null;
  // A launch already under way when the message arrived counts from the commit: wake 0, the rest of its wait is seen.
  return {
    wokeAt: first !== null && first < from ? from : first,
    wakeRetried: claims.some((c) => !launched(c)),
  };
}

// True when another posted answer already covers the user message (exactly-once guard).
function alreadyAnswered(db, reply, m) {
  const here = db
    .prepare(ANSWERED_HERE_SQL)
    .get(
      reply.delivery_id,
      reply.user_principal_id,
      reply.conversation_id,
      m.created_at,
      reply.agent_principal_id,
    );
  return Boolean(
    here ||
      db
        .prepare(ANSWERED_ELSEWHERE_SQL)
        .get(
          reply.user_principal_id,
          m.created_at,
          reply.conversation_id,
          reply.agent_principal_id,
        ),
  );
}

function hopEvent(db, reply, m) {
  const copies = db.prepare(ENDPOINTS_SQL).all(reply.agent_principal_id, m.id);
  if (copies.length === 0) return null; // not addressed to the replying agent
  const earliest = (key) =>
    copies
      .map((c) => c[key])
      .filter(Boolean)
      .sort()[0] ?? null;
  // shortcut: runtime and agent name come from the endpoint first addressed, not the one that answered; upgrade if takeovers show a mismatch.
  const [first] = copies;
  const endpointIds = [...new Set(copies.map((c) => c.endpoint_id))];
  return {
    event: HOP_EVENT,
    user_message_id: m.id,
    reply_id: reply.reply_id,
    conversation_id: reply.conversation_id,
    agent: first.agent,
    runtime: first.runtime ?? null,
    channel: channelFamily(m.channel),
    reply_channel: channelFamily(reply.reply_channel),
    ...hopsFromFacts({
      sentAt: m.sent_at,
      committedAt: m.created_at,
      ...wakeFacts(db, endpointIds, { from: m.created_at, to: reply.reply_at }),
      readAt: earliest("read_at"),
      ackedAt: earliest("acknowledged_at"),
      replyAt: reply.reply_at,
      postedAt: reply.posted_at,
    }),
  };
}

// Computes the events for a just-delivered route delivery. Call after the delivery.complete transaction
// committed (the daemon is serialized, so no other completion interleaves). Never throws: a failure logs a
// warn and the reply has already gone out.
export function userReplyHopEvents(context, deliveryId) {
  const startedAt = Date.now();
  try {
    const { db } = context;
    const row = db.prepare(REPLY_SQL).get(deliveryId);
    if (!row) return [];
    const reply = { ...row, delivery_id: deliveryId };
    const from = new Date(
      Date.parse(reply.reply_at) - FIRST_REPLY_WINDOW_MS,
    ).toISOString();
    return db
      .prepare(CANDIDATES_SQL)
      .all(reply.conversation_id, reply.user_principal_id, from, reply.reply_at)
      .filter((m) => !alreadyAnswered(db, reply, m))
      .map((m) => hopEvent(db, reply, m))
      .filter(Boolean)
      .map((event) => ({ ...event, latency_ms: Date.now() - startedAt }));
  } catch (err) {
    context.logger?.warn({
      event: "user_reply_hops_failed",
      delivery_id: deliveryId,
      error: err.message,
      stack: err.stack,
      status: "error",
    });
    return [];
  }
}

export function logUserReplyHops(context, events, deliveryId) {
  for (const entry of events) {
    try {
      context.logger?.info(entry);
    } catch (err) {
      context.logger?.warn?.({
        event: "user_reply_hops_failed",
        delivery_id: deliveryId,
        error: err.message,
        status: "error",
      });
    }
  }
}

// The one call delivery.complete makes, after its transaction committed. Nothing here may throw: the reply has
// gone out, and a consumer that sees an error would post it again. If even the logger fails, console is the last resort.
export function emitUserReplyHops(context, deliveryId) {
  try {
    logUserReplyHops(
      context,
      userReplyHopEvents(context, deliveryId),
      deliveryId,
    );
  } catch (err) {
    console.warn(
      JSON.stringify({
        event: "user_reply_hops_failed",
        delivery_id: deliveryId,
        error: err.message,
        status: "error",
      }),
    );
  }
}
