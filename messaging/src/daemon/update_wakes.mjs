// Scheduled-wake bookkeeping for lifecycle effects (thread-followups C2/C3):
// an `update` may carry `wake_at`; any update or close on an attempt cancels
// its pending wakes first, so a new `--at` replaces an earlier one and a
// complete/cancel leaves nothing to fire. Runs in the commit's transaction.

import { TightbeamError } from "../protocol/envelope.mjs";
import {
  cancelUnfiredWakes,
  cancelWakesForAttempt,
  insertWake,
} from "./scheduled_wakes.mjs";
import {
  ASK_KINDS,
  keptUserWake,
  readUpdateKind,
} from "./user_request_state.mjs";

// Validates the optional update-only fields (`acknowledgement`, `wake_at`) onto `effect`.
export function readUpdateFields(declaredEffect, effect) {
  const { acknowledgement, wake_at: wakeAt } = declaredEffect;
  if (acknowledgement !== undefined) {
    if (acknowledgement !== true)
      throw new TightbeamError(
        "malformed_request",
        "obligation_effect.acknowledgement must be true when present",
        { field: "acknowledgement" },
      );
    effect.acknowledgement = true;
  }
  readUpdateKind(declaredEffect, effect);
  if (wakeAt === undefined) return;
  const parsed = typeof wakeAt === "string" ? Date.parse(wakeAt) : NaN;
  if (Number.isNaN(parsed) || new Date(parsed).toISOString() !== wakeAt)
    throw new TightbeamError(
      "malformed_request",
      "obligation_effect.wake_at must be an ISO-8601 UTC timestamp",
      { field: "wake_at" },
    );
  effect.wake_at = wakeAt;
}

const WAKE_EFFECTS = new Set([
  "update",
  "handoff.offer",
  "close.fulfilled",
  "close.cancelled",
]);

// The node and every open-or-closed descendant: a root close covers its attempts.
function subtreeIds(db, nodeId) {
  return db
    .prepare(
      `WITH RECURSIVE tree(id) AS (
         SELECT ? UNION SELECT o.id FROM obligations o JOIN tree t ON o.parent_id = t.id
       ) SELECT id FROM tree`,
    )
    .all(nodeId)
    .map((row) => row.id);
}

// A user request (ac-9akau) keeps its park or eta wake across an update that names none: a quiet
// status is not a report to the user. An ask waits on the user and leaves no wake.
const pendingAtWake = (db, attemptId) =>
  db
    .prepare(
      "SELECT wake_at FROM scheduled_wakes WHERE attempt_id = ? AND reason = 'at' AND fired_at IS NULL AND cancelled_at IS NULL ORDER BY wake_at DESC LIMIT 1",
    )
    .get(attemptId)?.wake_at ?? null;

// A quiet status (ac-9akau) tells the user nothing, so it is not a report: a fired wake keeps its
// 1 h check. Only an update that sets its own wake replaces it.
const keepsFiredWake = (effect, quiet) => quiet && !effect.wake_at;

export function applyWakeEffects(db, { effect, now, quiet = false }) {
  if (!WAKE_EFFECTS.has(effect.type)) return;
  const pendingAt =
    effect.type === "update" ? pendingAtWake(db, effect.obligation_id) : null;
  const cancel = keepsFiredWake(effect, quiet)
    ? cancelUnfiredWakes
    : cancelWakesForAttempt;
  for (const id of subtreeIds(db, effect.obligation_id)) cancel(db, id, now);
  if (effect.type !== "update") return;
  const wakeAt =
    effect.wake_at ??
    effect.eta_at ??
    keptUserWake(db, { attemptId: effect.obligation_id, pendingAt, now });
  if (wakeAt && !ASK_KINDS.has(effect.kind))
    insertWake(db, {
      attemptId: effect.obligation_id,
      endpointId: effect.sender_endpoint_id,
      reason: "at",
      wakeAt,
    });
}
