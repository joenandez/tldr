// Per-request user message budget (ac-9akau): a user request gets one ack, then one result, plus
// only typed messages (clarify, blocker, slip, a rate-limited milestone). The state is derived from
// facts other mechanisms own: the root's update effects (every attempt, so a recovery, transfer or
// replacement session keeps it), their live channel deliveries, and the thread's inbound messages.
//   received -> working (first update that reached a channel: the ack) -> waiting_on_user (ask)
//   working  -> parked (a pending `at` wake) -> done (close). An inbound user message after the ask -> working.
import { TightbeamError } from "../protocol/envelope.mjs";
import { hasPendingWake } from "./scheduled_wakes.mjs";

export const UPDATE_KINDS = ["clarify", "blocker", "milestone", "slip"];
export const ASK_KINDS = new Set(["clarify", "blocker"]);
export const MILESTONE_GAP_MS = 30 * 60 * 1000;

// A message reached (or is on its way to) a user channel: a channel copy that did not fail.
const LIVE_CHANNEL_COPY = `EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id = m.id
  AND d.channel_route_id IS NOT NULL AND d.state NOT IN ('failed', 'cancelled'))`;

// The root opened by a channel-origin message (a user request) above `nodeId`, else null.
export function userRequestRoot(db, nodeId) {
  return (
    db
      .prepare(
        `WITH RECURSIVE up(id, parent_id) AS (
           SELECT id, parent_id FROM obligations WHERE id = ?
           UNION SELECT o.id, o.parent_id FROM obligations o JOIN up ON o.id = up.parent_id
         )
         SELECT o.id, o.conversation_id, o.ack_accepted_at
           FROM up
           JOIN obligations o ON o.id = up.id
           CROSS JOIN message_effects me ON me.obligation_id = up.id AND me.effect = 'open' -- CROSS pins the order: the chain, then an obligation_id seek, not a scan of every effect
           JOIN messages m ON m.id = me.message_id
          WHERE up.parent_id IS NULL AND m.origin_channel_route_id IS NOT NULL`,
      )
      .get(nodeId) ?? null
  );
}

function declarationOf(payload) {
  try {
    return JSON.parse(payload)?.declaration ?? {};
  } catch {
    return {};
  }
}

// Every update on the root's attempts, oldest first, with whether it reached a user channel.
const rootUpdates = (db, rootId) =>
  db
    .prepare(
      `SELECT m.rowid AS seq, me.created_at AS at, me.effect_payload, ${LIVE_CHANNEL_COPY} AS live
         FROM message_effects me
         JOIN messages m ON m.id = me.message_id
         JOIN obligations a ON a.id = me.obligation_id
        WHERE a.parent_id = ? AND a.role = 'attempt' AND me.effect = 'update'
        ORDER BY m.rowid`,
    )
    .all(rootId)
    .map((row) => ({
      seq: row.seq,
      at: row.at,
      live: row.live === 1,
      declaration: declarationOf(row.effect_payload),
    }));

// An inbound (user-written, channel-origin) message in the thread after message `seq`.
const userSpokeAfter = (db, conversationId, seq) =>
  Boolean(
    db
      .prepare(
        "SELECT 1 FROM messages WHERE conversation_id = ? AND origin_channel_route_id IS NOT NULL AND rowid > ? LIMIT 1",
      )
      .get(conversationId, seq),
  );

/**
 * The derived state of the user request above `nodeId` (an attempt or the root), or null for
 * agent-to-agent work and for nodes under a delegation.
 */
export function userRequestState(db, nodeId) {
  const node = db
    .prepare("SELECT id, role FROM obligations WHERE id = ?")
    .get(nodeId);
  if (node?.role !== "attempt" && node?.role !== "root") return null;
  const root = userRequestRoot(db, nodeId);
  if (!root) return null;
  const updates = rootUpdates(db, root.id);
  const visible = updates.filter((update) => update.live);
  const etaAt =
    updates.findLast((update) => update.declaration.eta_at)?.declaration
      .eta_at ?? null;
  const first = visible[0] ?? null;
  const last = visible.at(-1) ?? null;
  const spoke = last
    ? userSpokeAfter(db, root.conversation_id, last.seq)
    : false;
  return {
    rootId: root.id,
    conversationId: root.conversation_id,
    acknowledged: Boolean(first) || root.ack_accepted_at !== null,
    ackAt: first?.at ?? root.ack_accepted_at,
    ackSeq: first?.seq ?? null,
    lastVisibleAt: last?.at ?? root.ack_accepted_at,
    etaAt,
    waitingOnUser:
      Boolean(last && ASK_KINDS.has(last.declaration.kind)) && !spoke,
    // The user wrote since the agent's last message: one answer is owed, so the next update notifies.
    userSpokeSinceLast: spoke,
  };
}

function refuse(message, details) {
  throw new TightbeamError("obligation_conflict", message, {
    field: "obligation_effect.kind",
    ...details,
  });
}

/** An untyped, non-ack update on an acknowledged user request with nothing new from the user. */
const isPlainUpdate = (effect) => !effect.acknowledgement && !effect.kind;
const nothingOwed = (state) => state.acknowledged && !state.userSpokeSinceLast;

export function isQuietUpdate(state, effect) {
  return Boolean(state) && isPlainUpdate(effect) && nothingOwed(state);
}

function checkMilestone(state, now) {
  const halfAt = state.etaAt
    ? Date.parse(state.ackAt) +
      (Date.parse(state.etaAt) - Date.parse(state.ackAt)) / 2
    : 0;
  const allowedMs = Math.max(
    Date.parse(state.lastVisibleAt) + MILESTONE_GAP_MS,
    halfAt,
  );
  if (Date.parse(now) >= allowedMs) return;
  const allowedAt = new Date(allowedMs).toISOString();
  refuse(
    `a milestone is allowed only 30 min after your last message to the user and past half your eta; next allowed at ${allowedAt}. Send nothing now, or use --kind slip with a new --eta if your time will slip`,
    { allowed_at: allowedAt },
  );
}

/**
 * The budget check for an `update` on user work, run before its effect row is written.
 * Returns `{ quiet }` (quiet: a status that reaches no channel) or null for agent-to-agent work.
 */
export function checkUserUpdate(db, { node, effect, now }) {
  const state = userRequestState(db, node.id);
  if (!state || node.role !== "attempt") return null;
  if (effect.kind === "slip" && !effect.eta_at)
    refuse("a slip needs the new time: add --eta");
  if (
    effect.eta_at &&
    !effect.kind &&
    !effect.acknowledgement &&
    state.acknowledged
  )
    refuse("after the ack, an eta moves only with a slip: add --kind slip");
  if (
    effect.kind === "milestone" &&
    state.acknowledged &&
    !state.userSpokeSinceLast
  )
    checkMilestone(state, now);
  return { quiet: isQuietUpdate(state, effect) };
}

// A plain agent follow-up after the ack that reached a user channel: a result already sent, for
// example by another session of the agent. A typed update (slip, milestone, ask) is not a result.
const resultSent = (db, state) =>
  state.ackSeq !== null &&
  Boolean(
    db
      .prepare(
        `SELECT 1 FROM messages m JOIN message_effects me ON me.message_id = m.id AND me.effect = 'none'
          WHERE m.conversation_id = ? AND m.rowid > ? AND m.origin_channel_route_id IS NULL
            AND ${LIVE_CHANNEL_COPY} LIMIT 1`,
      )
      .get(state.conversationId, state.ackSeq),
  );

/** A bodyless complete closes a user request silently, and only once a result already reached the user. */
export function checkSilentClose(db, { node }) {
  const state = node.role === "root" ? userRequestState(db, node.id) : null;
  if (!state)
    throw new TightbeamError(
      "obligation_conflict",
      node.role === "root"
        ? 'only a user request can close silently; complete it with --body "<result>"'
        : 'delegated work reports its result to its requester: complete it with --body "<result>"',
      { field: "obligation_effect.silent" },
    );
  if (!resultSent(db, state))
    throw new TightbeamError(
      "obligation_conflict",
      'no result has reached the user on this request yet (an ack is not a result); complete it with --body "<result>"',
      { field: "obligation_effect.silent" },
    );
}

const pendingAtWake = (db, { attemptId, sql, arg }) =>
  Boolean(
    db
      .prepare(
        `SELECT 1 FROM scheduled_wakes WHERE attempt_id = ? AND reason = 'at' AND ${sql} AND fired_at IS NULL AND cancelled_at IS NULL LIMIT 1`,
      )
      .get(attemptId, arg),
  );

// The park this attempt set and still waits on (ac-jfv.332): its latest update that set or dropped a
// wake was a park (`wake_at`: park --until, delegate --at), not an eta (ack, slip) or an ask, and that
// wake is still pending. A quiet status keeps it (update_wakes.mjs keptUserWake). Read from the
// effects, not by comparing times: a park until the eta is still a park. An attempt with no such
// update of its own (a replacement attempt; a wake no update wrote) falls back to: a pending `at`
// wake that is not at the request's eta.
function parkPending(db, attemptId, etaAt) {
  const last = db
    .prepare(
      `SELECT json_extract(me.effect_payload, '$.declaration.wake_at') AS wake_at,
              json_extract(me.effect_payload, '$.declaration.kind') AS kind
         FROM message_effects me JOIN messages m ON m.id = me.message_id
        WHERE me.obligation_id = ? AND me.effect = 'update'
          AND (json_extract(me.effect_payload, '$.declaration.wake_at') IS NOT NULL
            OR json_extract(me.effect_payload, '$.declaration.eta_at') IS NOT NULL
            OR json_extract(me.effect_payload, '$.declaration.kind') IN ('clarify', 'blocker'))
        ORDER BY m.rowid DESC LIMIT 1`,
    )
    .get(attemptId);
  if (!last)
    return pendingAtWake(db, {
      attemptId,
      sql: "wake_at IS NOT ?",
      arg: etaAt,
    });
  if (typeof last.wake_at !== "string" || ASK_KINDS.has(last.kind))
    return false;
  return pendingAtWake(db, {
    attemptId,
    sql: "wake_at = ?",
    arg: last.wake_at,
  });
}

/**
 * Whether Stop lets a held attempt go (ac-jfv.332). A user request: only while parked or waiting on
 * the user; an ack or slip is not cover, since its eta wake only backs up a forgotten result.
 * Agent-to-agent work: any pending wake. Open child work is checked by the caller.
 */
export function userRequestCovered(db, attemptId) {
  const state = userRequestState(db, attemptId);
  if (!state) return hasPendingWake(db, attemptId);
  return state.waitingOnUser || parkPending(db, attemptId, state.etaAt);
}

/**
 * The wake a user request keeps when an update names none: none while waiting on the user, else
 * its pending `at` wake (park or eta) if still ahead. Undefined for agent-to-agent work.
 */
export function keptUserWake(db, { attemptId, pendingAt, now }) {
  const state = userRequestState(db, attemptId);
  if (!state) return undefined;
  if (state.waitingOnUser) return null;
  const ahead = [pendingAt, state.etaAt].filter((at) => at && at > now);
  return ahead[0] ?? null;
}

/** Validates the optional close.fulfilled `silent` flag onto `effect`. */
export function readSilentClose(declaredEffect, effect) {
  if (declaredEffect.silent === undefined) return;
  if (declaredEffect.silent !== true)
    throw new TightbeamError(
      "malformed_request",
      "obligation_effect.silent must be true when present",
      { field: "silent" },
    );
  effect.silent = true;
}

const isoField = (value, field) => {
  const parsed = typeof value === "string" ? Date.parse(value) : NaN;
  if (Number.isNaN(parsed) || new Date(parsed).toISOString() !== value)
    throw new TightbeamError(
      "malformed_request",
      `obligation_effect.${field} must be an ISO-8601 UTC timestamp`,
      { field },
    );
  return value;
};

/** Validates the optional update `kind` and `eta_at` onto `effect`. */
export function readUpdateKind(declaredEffect, effect) {
  const { kind, eta_at: etaAt } = declaredEffect;
  if (kind !== undefined) {
    if (!UPDATE_KINDS.includes(kind))
      throw new TightbeamError(
        "malformed_request",
        `obligation_effect.kind must be one of ${UPDATE_KINDS.join(", ")}`,
        { field: "kind" },
      );
    effect.kind = kind;
  }
  if (etaAt !== undefined) effect.eta_at = isoField(etaAt, "eta_at");
  if (ASK_KINDS.has(effect.kind) && (effect.eta_at || declaredEffect.wake_at))
    throw new TightbeamError(
      "malformed_request",
      "an ask waits on the user: it takes no eta or wake time",
      { field: "kind" },
    );
}
