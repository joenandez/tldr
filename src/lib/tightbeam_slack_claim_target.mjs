// The target of an outbound Slack claim (stored identity, owner, route), held between claims.
import { daemonBusy, noAnswer } from "./tightbeam_inprocess_request.mjs";
import { ownerOf, slackRouteOf } from "./tightbeam_slack_commit_target.mjs";
import { fail, leftOf } from "./tightbeam_slack_support.mjs";

const sameIdentity = (a, b) =>
  a?.app_id === b?.app_id && a?.app_secret === b?.app_secret;

// Failures of a resolve the daemon did not answer: kept apart from the stale signals (a refusal, no
// owner, no route), so a deadline miss or a restart does not drop the cache.
export const unansweredResolves = new WeakSet();

const unresolved = (code, { unanswered, busy }) => {
  const failed = fail(code, busy ? { timed_out: true } : {});
  if (unanswered) unansweredResolves.add(failed);
  return failed;
};

// The sender of one resolve: each call bounded by the deadline; `state` notes a call with no answer.
function resolveSender(ctx, { identity, deadlineAt }, state) {
  return async (op, payload) => {
    const result = await ctx.request(identity, op, payload, leftOf(deadlineAt));
    state.unanswered ||= noAnswer(result);
    state.busy ||= daemonBusy(result);
    return result;
  };
}

// The owner registration and the route list, over the daemon socket: the calls the
// CLI's registerOwner and listWith make, with the same payloads.
async function resolveTarget(ctx, { identity, deadlineAt = null }) {
  const state = { unanswered: false, busy: false };
  const send = resolveSender(ctx, { identity, deadlineAt }, state);
  const owner = identity ? await ownerOf(send) : null;
  const route = owner
    ? slackRouteOf(await send("channel.route.list", {}))
    : null;
  const problem = !owner ? "not_configured" : !route && "route_unavailable";
  if (problem) return unresolved(problem, state);
  return { identity, owner, endpointId: owner.endpoint.endpoint_id, route };
}

// Tightbeam answers claim_held for a retired or unknown route id as for an idle one, and still
// hands out a retired route's leftover deliveries, so a held target is looked up again after
// this long: a route re-created under the same credentials (Slack repair) stalls posts at most
// this long plus the first lookup the daemon answers.
const TARGET_TTL_MS = 5 * 60_000;

// What earlier claims resolved is dropped on a failed resolve or a claim failure other than
// claim_held (idle), as either may mean the owner, route or authority is stale. The failure then
// says so with cache_reset, and the next claim resolves afresh. No answer is no such signal
// and keeps the cache: dropping it made every tick after a miss cold again.
export function dropCache(cache, failed, hadTarget) {
  Object.assign(cache, { capable: false, target: null });
  return hadTarget ? { ...failed, cache_reset: 1 } : failed;
}

// A held target past its TTL is looked up again beside the claims, never in front of one: the lookup
// is three daemon calls, and a claim that waited for it posted nothing while they timed out.
// One at a time. Only an answer changes the cache; no answer leaves it, and the next claim
// starts the lookup again.
function refreshTarget(ctx, cache, held) {
  if (cache.refreshing) return;
  const finish = ctx.begin("tightbeam_slack_target_refresh");
  cache.refreshing = resolveTarget(ctx, { identity: held.identity })
    .then((target) => {
      const missed = unansweredResolves.has(target);
      finish(target.ok === false ? target.code : "ok", { unanswered: missed });
      if (cache.target !== held || missed) return; // replaced or dropped meanwhile, or no answer
      if (target.ok === false) dropCache(cache, target, held);
      else Object.assign(cache, { target, resolvedAt: Date.now() });
    })
    .catch((error) => finish("error", { message: error?.message }))
    .finally(() => {
      cache.refreshing = null;
    });
}

// The held target is used while the stored identity is unchanged: no owner registration, no route
// list. None held (the first claim, a dropped cache, new credentials): the claim resolves it.
export async function claimTarget(ctx, { cache, deadlineAt = null }) {
  const identity = await ctx.safeIdentity();
  const held = cache.target;
  if (!held || !sameIdentity(held.identity, identity))
    return resolveTarget(ctx, { identity, deadlineAt });
  if (Date.now() - cache.resolvedAt >= TARGET_TTL_MS)
    refreshTarget(ctx, cache, held);
  return held;
}
