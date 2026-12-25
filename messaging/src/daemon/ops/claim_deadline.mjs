import { TightbeamError } from "../../protocol/envelope.mjs";

// `answer_by` (epoch ms): when the caller stops waiting. After a stall the daemon reads a queued claim
// whose caller is gone; a grant would hold the delivery for its lease and leave the caller's next
// claim nothing to take.
export function refuseAbandonedClaim(context, answerBy) {
  if (answerBy === undefined) return;
  if (!Number.isFinite(answerBy)) {
    throw new TightbeamError(
      "malformed_request",
      "answer_by must be a time in epoch milliseconds when present",
      { field: "answer_by" },
    );
  }
  const lateMs = Date.now() - answerBy;
  if (lateMs < 0) return;
  context.logger?.info?.({
    event: "delivery_claim.abandoned",
    params: { late_ms: lateMs },
    result: "claim_held",
    status: "ok",
  });
  throw new TightbeamError(
    "claim_held",
    "the caller stopped waiting for this claim before the daemon read it",
  );
}
