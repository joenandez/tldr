// The resumer tick holds the daemon's event loop, and accept + handshake run only between ticks. Under host load a
// tick's wall time is many times its CPU time (ac-uzvtr: 2.7 s CPU in a 158 s profile, clients refused after 10 s),
// so the candidate loop is bounded in wall-clock time.
//
// What is bounded: the candidate loop only. The preamble before it (watch reconciliation, successor materialisation,
// stalled-holder settling, the attributable-failure sweep) and the work of one candidate are not, so a tick can still
// run long. The budget is measured from the start of the tick, so a slow preamble leaves the loop one candidate.

export const RESUME_TICK_BUDGET_MS = 250; // checked between candidates: one candidate is the granularity

const keyOf = (candidate) => [candidate.created_at, candidate.id];
const after = (candidate, [createdAt, id]) =>
  candidate.created_at > createdAt ||
  (candidate.created_at === createdAt && candidate.id > id);

/**
 * The candidates one tick may take, in query order (created_at, id) starting after the last candidate a tick took
 * and wrapping at the end. The cursor is that key, not a position, so launches that leave the queue and requests that
 * arrive between ticks do not move it past an unserved request. Always yields at least one; past the budget the rest
 * wait for the next tick. `startedAtMs` is when the tick began and `clock` is the tick's injected clock.
 */
export function* budgetedCandidates(
  context,
  candidates,
  { clock, startedAtMs, budgetMs = RESUME_TICK_BUDGET_MS },
) {
  const last = context.resumeCandidateCursor;
  const found = last
    ? candidates.findIndex((candidate) => after(candidate, last))
    : 0;
  const start = found === -1 ? 0 : found;
  for (let index = 0; index < candidates.length; index += 1) {
    if (index > 0 && clock().getTime() - startedAtMs > budgetMs) return;
    const candidate = candidates[(start + index) % candidates.length];
    context.resumeCandidateCursor = keyOf(candidate);
    yield candidate;
  }
  context.resumeCandidateCursor = null; // a full pass: the next tick starts at the oldest request again
}
