// The resume tick: the one place in Tightbeam that starts a process.
//
// Plan phase 4 «Resume: the daemon spawns directly». This is not a
// scheduler (plan Out-of-Bounds 1): it holds no queue of future work, no
// cron, no capacity control of its own and no retry policy of its own (the one
// bound is how long a tick's candidate loop may run: resume_tick_budget.mjs). It reads the
// durable `resume_requests` queue the daemon already writes, admits the
// oldest pending request per endpoint through the existing bounded-lease
// primitive (`ops/claims_shared.mjs`), and starts one child per admitted
// endpoint. While that request's lease is active, sibling requests for the
// endpoint stay pending so the one resumed session can explicitly receive them. The claim
// lease IS the spawn-confirmation window: a spawn that never confirms
// lets its lease expire, the next tick reaps it and carries
// `claims.attempt_count` forward, and the request is failed terminally
// once that count reaches MAX_RESUME_ATTEMPTS (`ops/resume_fail.mjs`, the
// cap this repository already ships). No `resume_requests` column is
// added for any of it, and no jitter or dead-letter file exists (plan
// Out-of-Bounds 7). Two backoffs exist: for a provider that refuses its
// credentials (AUTH_RETRY_DELAYS_MS), and between availability-takeover
// attempts (TAKEOVER_RETRY_BASE_MS, item 48). In both the failed launch's
// own claim stays held with a later lease expiry, so the same lease is the
// delay.
//
// Confirmation is exact `message.receive` of the request's own message,
// which records the receiving owner tuple before completing the request.
//
// The daemon claims only requests whose `endpoints.runtime` names a
// daemon-strategy record in the registry snapshot (builtins plus
// admin-registered manifests). Every other pending request is left
// `pending` for an external `resume.claim`, which is what keeps the
// plug-in point live. Stored legacy spellings ('claude' rows persisted
// before canonical ids) are selected through their equivalence class and
// never rewritten.

import { spawn } from 'node:child_process';
import { randomBytes, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { withTransaction } from './db.mjs';
import { holdLimitedLaunch } from './limit_note.mjs';
import { liveResumeChildFor, liveResumeChildren, trackResumeChild } from './resume_children.mjs';
export { liveResumeChildFor };
import { runWatchReconciliation } from './watch_reconciler.mjs';
import { reconcileCustodyLoss } from './custody_reconciler.mjs';
import { sweepStaleChannelCopies } from './channel_copy_sweep.mjs';
import { acquireClaim, reapExpired, releaseClaim, resolveLeaseMs, retireAbandonedRequest, routeExistingMessage, DEFAULT_LEASE_MS } from './ops/claims_shared.mjs';
import { MAX_RESUME_ATTEMPTS, USAGE_LIMIT_NOTICE, USAGE_LIMIT_REASON, holdClaimForLimit, holdIfLimited, limitOutcome, jsonLine, limitRefused, usageLimitFromLines, withoutLimitEvidence, EXACT_SESSION_UNAVAILABLE, CODEX_HOST_UNKNOWN, CODEX_QUEUE_REFUSED, CODEX_QUEUE_FAILED, hostedAttentionSource, trackedRootSql } from './ops/resume_fail.mjs';
import { selectablePendingSql, selectableRuntimes } from './resume_candidate.mjs';
import { prepareResumeDebugLog, stderrTail } from './resume_debug_log.mjs';
export { RESUME_DEBUG_RETAINED_BYTES, RESUME_DEBUG_RETAINED_LOGS } from './resume_debug_log.mjs';
import { removeWakePromptFile, withBriefFile, writeWakeBriefFile } from './wake_prompt_file.mjs';
import { COPILOT_SESSION_UNAVAILABLE, copilotLoadFailed, planCopilotWake, refuseCopilotWake, wakeStdin } from './copilot_wake.mjs';
import { fenceSnapshotFor, fencedAgentOf, refuseFencedHome } from './home_fence.mjs';
import { WAKE_MESSAGE_ID } from '../runtimes/copilot_wake_contract.mjs';
import { launchCommand } from '../runtimes/launch_seam.mjs';
import { createRuntimeRegistry } from '../runtimes/registry.mjs';
import { generateId } from '../protocol/ids.mjs';
import { parseBodyMessageIds } from '../protocol/arrival_block.mjs';
import { validateRecoveryContextState } from './ops/recovery_context.mjs';
import { runScheduledWakes } from './scheduled_wake_pass.mjs';
import { settleHolderDeath } from './holder_death.mjs';
import { replacementComing, settleStalledHolders } from './holder_stall.mjs';
import { decideSupervisedExit, NOT_SUPERSEDED_ENDPOINT } from './supervised_exit.mjs';
import { hasUnreadScheduledWake } from './scheduled_wakes.mjs';
import { endpointHasWakingUnreadSql, RECOVERY_REPLACEMENT_ROUTE_REASON, stageTerminalResumeFailureNotice } from './lifecycle_transition.mjs';
import { logGoneCwdNotice, noticeSenderOfGoneCwd, tellSendersNotWoken } from './cwd_gone_notice.mjs';
import { DEAD_HEADLESS_EXIT_SQL, successorBranchFor } from './listener_owner_loss.mjs';
import { DEFAULT_RESUME_STALE_AFTER_MS, ELIGIBLE_SUCCESSOR_DELIVERY_SQL, pushLiveDeliveryEvents } from './ops/message_shared.mjs';
import { maybeRequestHostWake } from './session_host.mjs';
import { runBusyLineSweep } from './busy_line.mjs';
import { renderNotification } from '../cli/arrival_notification.mjs';
import { wokenRunEnv } from '../protocol/session_env.mjs';
import { notificationContext } from './ops/notification_context.mjs';
import { endpointReadsInbox } from './ops/session_notice.mjs';
import { processObserverFor } from './process_table.mjs';
import { observeOwnerLiveness, readOwnerFence, sameOwnerFence } from './owner_liveness.mjs';
import { classifyQueueRefusal, isHostProbePending, isThreadWriterConflict, onHostProbeLanded, threadHostObserverFor } from './codex_thread_host.mjs';
import { liveRunHost, pushToLiveRuns } from './run_input.mjs';
import { isSafeSessionId } from '../protocol/session_paths.mjs';
import { restoreTakeoverPredecessor } from './ops/takeover_reclaim.mjs';
import { asksNothingSql, earlierWorkExistsSql } from './ops/delivery_admission.mjs';
import { budgetedCandidates } from './resume_tick_budget.mjs';
import { UNRESOLVABLE_HOME, academyPrincipalRef, checkHomeRuntime, runtimeSwitchWake } from './runtime_follows_home.mjs';
import { homeAwareTick, homeKeepsRuntime } from './runtime_home_lookup.mjs';
import { scheduledResumeDecide, scheduledResumeRender } from './scheduled_resume_seam.mjs';

// One indexed query per second against the pending queue. Not a schedule:
// nothing is planned for a future time, the tick only asks whether the
// durable queue has anything in it right now.
export const RESUME_TICK_MS = 1000;
const BUSY_LINE_SWEEP_MS = 1000; // a 2-minute user wait gets its notice within ~1 s of the deadline

// The only endpoint custody the daemon may resume while provider-owned
// message admission remains unproved. Interactive and unknown modes keep a
// provider transcript owner, so a durable request must wait rather than
// starting a second process on the same transcript.
const RESUMER_LAUNCH_MODE = 'non_interactive';

// The ordinary endpoint states a resume may target.
//
//   dead  the process is gone; this is what a resume or a Case D(b) spawn
//         is for.
//   idle  a live session between turns, which `claude --resume` may join.
//
// `busy` is excluded and that exclusion is the point of the state: a busy
// endpoint is a live process MID-TURN, and starting a second runtime on
// top of it is the corruption the state exists to prevent. Routing
// declines to CREATE a request for a busy target
// (ops/message_shared.mjs routeDelivery), but a request created while the
// endpoint was idle or dead survives the endpoint going busy —
// endpoint.state.set deliberately completes nothing — so the state is
// tested again here, at the moment of the spawn, and once more inside the
// claim transaction below. `closed` is terminal and excluded for the same
// reason it takes no other write.
const RESUMABLE_ENDPOINT_STATES = Object.freeze(['dead', 'idle']);

// A terminated retirement is the sole exception to the ordinary
// non-interactive rule. It proves the old interactive/unknown owner exited,
// but only while every recorded ownership and listener fence still names the
// current endpoint. This predicate is used both when selecting and when
// claiming so a later owner/listener can only leave work pending.
function terminatedRetirementPredicate(requestAlias = null) {
  const requestSessionFence = requestAlias
    ? `AND ${requestAlias}.session_id IS NOT NULL
       AND length(${requestAlias}.session_id) > 0
       AND ${requestAlias}.session_id = e.provider_session_id`
    : '';
  return `
  e.state = 'dead'
  AND e.launch_mode IS NOT ?
  AND e.provider_session_id IS NOT NULL
  AND length(e.provider_session_id) > 0
  ${requestSessionFence}
  AND EXISTS (
    SELECT 1
      FROM endpoint_retirements retirement
      JOIN listeners retired_listener
        ON retired_listener.id = retirement.listener_id
       AND retired_listener.listener_generation = retirement.listener_generation
     WHERE retirement.endpoint_id = e.id
       AND retirement.state = 'terminated'
       AND retirement.confirmed_exit_at IS NOT NULL
       AND retirement.confirmed_exit_reason IS NOT NULL
       AND retirement.process_generation = e.process_generation
       AND retirement.provider_session_id IS e.provider_session_id
       AND retirement.owner_epoch IS e.owner_epoch
       AND retirement.owner_launch_token IS e.owner_launch_token
       AND retirement.owner_process_pid IS e.owner_process_pid
       AND retirement.owner_process_start_identity IS e.owner_process_start_identity
       AND retirement.owner_process_group_id IS e.owner_process_group_id
       AND retirement.owner_process_capture_source IS e.owner_process_capture_source
       AND retirement.owner_process_generation IS e.owner_process_generation
       AND retired_listener.endpoint_id = e.id
       AND retired_listener.process_generation = e.process_generation
       AND retired_listener.provider_session_id IS e.provider_session_id
       AND retired_listener.state = 'ended'
       AND NOT EXISTS (
         SELECT 1 FROM listeners newer_listener
          WHERE newer_listener.endpoint_id = e.id
            AND (
              newer_listener.process_generation > retirement.process_generation
              OR (newer_listener.process_generation = retirement.process_generation
                  AND newer_listener.listener_generation > retirement.listener_generation)
            )
       )
  )`;
}

// Item 42 C (Joe, 2026-09-29): an interactive or unknown-mode session whose
// owner process is gone is resumed IN THE BACKGROUND with the runtime's
// resume command — never by opening a pane. The proof is the owner-exit
// reconciler's observation (retirement_executor.mjs
// runOwnerProcessReconciliation): the recorded owner of the CURRENT
// generation was seen gone, and nothing has re-stamped the row since (every
// stamping seam clears owner_process_exited_at). While the owner is alive
// the row is idle or busy and routing only enqueues.
function ownerExitedPredicate(requestAlias = null) {
  const requestSessionFence = requestAlias
    ? `AND ${requestAlias}.session_id IS NOT NULL
       AND length(${requestAlias}.session_id) > 0
       AND ${requestAlias}.session_id = e.provider_session_id`
    : '';
  return `
  e.state = 'dead'
  AND e.launch_mode IS NOT ?
  AND e.provider_session_id IS NOT NULL
  AND length(e.provider_session_id) > 0
  ${requestSessionFence}
  AND e.owner_process_exited_at IS NOT NULL
  AND e.owner_process_pid IS NOT NULL
  AND e.owner_process_generation = e.process_generation`;
}

// Availability takeover deliberately has a different custody proof from a
// terminated retirement.  The reconciler already rotated the endpoint's
// owner token and wrote the one durable request; the resumer merely retries
// that recorded handoff.  In particular, no process observation and no
// endpoint_retirements row participates in this predicate.
function availabilityTakeoverPredicate(requestAlias) {
  return `
  (e.state = 'takeover_pending' OR (e.state = 'idle' AND e.launch_mode = 'non_interactive'))
  AND e.provider_session_id IS NOT NULL
  AND length(e.provider_session_id) > 0
  AND ${requestAlias}.reason = 'availability_takeover'
  AND ${requestAlias}.state = 'pending'
  AND ${requestAlias}.session_id = e.provider_session_id
  AND EXISTS (
    SELECT 1 FROM deliveries d
     WHERE d.endpoint_id = e.id
       AND d.message_id = ${requestAlias}.message_id
       AND d.state != 'failed'
       AND d.read_at IS NULL AND d.admitted_at IS NULL
       AND d.takeover_decided_at IS NOT NULL
       AND (
         (e.state = 'takeover_pending' AND d.admission_process_generation = e.process_generation)
         OR (e.state = 'idle' AND e.launch_mode = 'non_interactive' AND d.admission_process_generation = e.process_generation - 1)
       )
       AND d.admission_provider_session_id IS e.provider_session_id
       AND d.admission_owner_epoch = e.owner_epoch - 1
       AND d.admission_owner_launch_token IS NOT e.owner_launch_token
       AND NOT ${earlierWorkExistsSql('d', 'earlier', "earlier.endpoint_id = e.id AND earlier.state != 'failed' AND earlier.read_at IS NULL")}
  )
  AND NOT EXISTS (
    SELECT 1 FROM listeners newer
     WHERE newer.endpoint_id = e.id
       AND newer.process_generation > e.process_generation
  )`;
}

// An endpoint a replacement superseded was declared unresumable when that
// replacement was admitted (plan §2.2): it is never launched, materialized,
// or replaced again. Its lineage replacement is the only route to its work.
export function resumableEndpointPredicate(requestAlias = null) {
  const states = RESUMABLE_ENDPOINT_STATES.map(() => '?').join(',');
  return `((e.launch_mode = ? AND e.state IN (${states})) OR (${terminatedRetirementPredicate(requestAlias)}) OR (${ownerExitedPredicate(requestAlias)}))
    OR (${availabilityTakeoverPredicate(requestAlias)})`;
}

// The common launch fence. Whatever made an EXISTING session resumable
// (availability takeover, endpoint_dead, non-interactive endpoint_idle, owner
// exit), the owner is re-read from the endpoint row and observed freshly just
// before the claim: `alive` defers, and an owner that changed during the
// observation (tuple, process generation, epoch, or token) fails the fence.
// Unknown liveness (no tuple, `ps` unavailable, observation error) keeps the
// existing delivery behavior and launches; it is the takeover decision
// (listener_reconciler.mjs) that refuses to act without a fresh `gone`. A
// sessionless placeholder (`new:`, replacement) has no owner and is not
// fenced. A deferral takes no claim, so it spends no attempt.
function checkLaunchFence(db, endpointId, observeProcess, liveOwners, nowMs) {
  const before = readOwnerFence(db, endpointId);
  const observation = recentlyAlive(liveOwners, endpointId, before, nowMs) ?? observeOwnerLiveness(before, observeProcess);
  const after = readOwnerFence(db, endpointId);
  if (!sameOwnerFence(before, after)) return { outcome: 'deferred', liveness: observation.liveness, reason: 'owner_changed', owner: before };
  if (observation.liveness === 'alive' || observation.liveness === 'pending') {
    if (observation.liveness === 'alive' && !observation.reused) liveOwners.set(endpointId, { owner: before, observedAtMs: nowMs });
    return { outcome: 'deferred', liveness: observation.liveness, reason: observation.liveness === 'alive' ? 'owner_alive' : 'owner_observation_pending', owner: before };
  }
  liveOwners.delete(endpointId);
  return { outcome: 'launch', liveness: observation.liveness, reason: observation.reason, error: observation.error, owner: before };
}

// A live owner is re-observed at most once per window instead of running `ps`
// on every 1 s tick for every pending request. Only an `alive` reading of the
// exact same owner fence is reused, and reusing it can only defer: a launch
// always rests on a fresh observation.
const LIVE_OWNER_RECHECK_MS = 5_000;
const liveOwnerObservations = new WeakMap();

function liveOwnersFor(context) {
  let liveOwners = liveOwnerObservations.get(context);
  if (!liveOwners) {
    liveOwners = new Map();
    liveOwnerObservations.set(context, liveOwners);
  }
  return liveOwners;
}

// True while the fence's cached live-owner reading still holds: a wake it defers needs no home lookup in that window.
export const ownerRecentlyAlive = (context, endpointId, nowMs) => recentlyAlive(liveOwnersFor(context), endpointId, readOwnerFence(context.db, endpointId), nowMs) !== null;

function recentlyAlive(liveOwners, endpointId, owner, nowMs) {
  const cached = liveOwners.get(endpointId);
  if (!cached || !sameOwnerFence(cached.owner, owner)) return null;
  const ageMs = nowMs - cached.observedAtMs;
  if (ageMs < 0 || ageMs >= LIVE_OWNER_RECHECK_MS) return null;
  return { liveness: 'alive', reason: null, reused: true };
}

// A deferral repeats every 1 s tick while the owner lives; it logs once per
// distinct (liveness, reason) per request, and a launch always logs.
const loggedLaunchFenceDeferrals = new WeakMap();

function logLaunchFence(context, request, fence) {
  let logged = loggedLaunchFenceDeferrals.get(context);
  if (!logged) {
    logged = new Map();
    loggedLaunchFenceDeferrals.set(context, logged);
  }
  const deferred = fence.outcome === 'deferred';
  const key = `${fence.liveness}:${fence.reason}`;
  if (deferred) {
    if (logged.get(request.id) === key) return;
    logged.set(request.id, key);
  } else {
    logged.delete(request.id);
  }
  context.logger?.[deferred ? 'debug' : 'info']?.({
    event: 'resume.launch_fence',
    params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, request_reason: request.reason },
    result: { liveness: fence.liveness, outcome: fence.outcome, ...(fence.reason ? { reason: fence.reason } : {}), ...(fence.error ? { error: fence.error } : {}) },
    status: 'ok',
  });
}

// What stops a launch whatever its owner is doing: the endpoint woke or closed, or a sibling request holds a live claim.
// Reads only. The loop asks it before it builds a brief; the claim transaction asks again under the write lock.
function claimBlock(db, request, nowIso) {
  const current = db.prepare('SELECT state, launch_mode, owner_process_exited_at FROM endpoints WHERE id = ?').get(request.endpoint_id);
  if (!isResumerEligibleEndpoint(db, request.endpoint_id, request.id) || !endpointHasWakingUnread(db, request.endpoint_id)) {
    return { skipped: true, endpointState: current?.state ?? null, endpointLaunchMode: current?.launch_mode ?? null };
  }
  const activeEndpointClaim = db
    .prepare(
      `SELECT active.id AS active_request_id, active_claim.lease_expires_at AS lease_expires_at
         FROM resume_requests active
         JOIN claims active_claim ON active_claim.resource_type = 'resume_request' AND active_claim.resource_id = active.id AND active_claim.state = 'claimed'
        WHERE active.endpoint_id = ? AND active.id != ? AND active.state = 'claimed' AND active_claim.lease_expires_at > ?
        ORDER BY active_claim.claimed_at ASC, active.id ASC
        LIMIT 1`,
    )
    .get(request.endpoint_id, request.id, nowIso);
  return activeEndpointClaim ? { skipped: true, activeEndpointClaim } : { current };
}

// The request stays pending for a later tick; no attempt is spent.
function logClaimSkip({ context, request, claim, now }) {
  if (claim.launchFence) {
    logLaunchFence(context, request, claim.launchFence);
    if (claim.launchFence.reason === 'owner_alive') maybeRequestHostWake(context, { endpointId: request.endpoint_id, wakeId: request.id, now });
  } else if (claim.activeEndpointClaim) {
    logEndpointLaunchCoalesced(context.logger, {
      endpointId: request.endpoint_id,
      queuedRequestId: request.id,
      activeRequestId: claim.activeEndpointClaim.active_request_id,
      leaseExpiresAt: claim.activeEndpointClaim.lease_expires_at,
    });
  } else {
    context.logger?.info({
      event: 'resume_skipped_endpoint_not_resumable',
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      endpoint_state: claim.endpointState,
      endpoint_launch_mode: claim.endpointLaunchMode,
    });
  }
}

export function resumableEndpointParams() {
  return [RESUMER_LAUNCH_MODE, ...RESUMABLE_ENDPOINT_STATES, RESUMER_LAUNCH_MODE, RESUMER_LAUNCH_MODE];
}

// The resume path a launch takes, for the boundary log: which proof made
// the endpoint resumable. Mirrors resumableEndpointPredicate's branches.
function resumePathFor(endpoint) {
  if (!endpoint) return 'unknown';
  if (endpoint.state === 'takeover_pending') return 'availability_takeover';
  if (endpoint.launch_mode === RESUMER_LAUNCH_MODE) return endpoint.state === 'dead' ? 'noninteractive_dead' : 'noninteractive_idle';
  return endpoint.owner_process_exited_at ? 'headless_owner_exited' : 'headless_retirement_terminated';
}

function isResumerEligibleEndpoint(db, endpointId, requestId) {
  return Boolean(
    db
      .prepare(`SELECT 1 FROM endpoints e JOIN resume_requests r ON r.id = ? WHERE e.id = ? AND (${resumableEndpointPredicate('r')})`)
      .get(requestId, endpointId, ...resumableEndpointParams()),
  );
}

function unreadDeliveriesForEndpoint(db, endpointId) {
  return db
    .prepare(
      `SELECT d.id, d.message_id, d.takeover_decided_at, m.body,
              m.origin = 'inbound' AND m.origin_channel_route_id IS NOT NULL AS has_external_origin
         FROM deliveries d JOIN messages m ON m.id = d.message_id
        WHERE d.endpoint_id = ? AND d.state != 'failed' AND d.read_at IS NULL
        ORDER BY ${asksNothingSql('d')} ASC, d.created_at ASC, d.id ASC`,
    )
    .all(endpointId);
}

/**
 * The unread user messages whose body rides the brief (id -> body).
 * Only a leading run of them, in admission order (live work, then closed work):
 * the busy mark receipts so, and a body shown behind a bodiless
 * unread one could never be marked read. A typed notice, a takeover-decided
 * delivery and every takeover-relaunch delivery carry none (no receipt path
 * could mark them from a shown body), and they end the run.
 */
export function briefBodies(unread, { pendingContext = new Map(), takeover = false } = {}) {
  const bodies = new Map();
  if (takeover) return bodies;
  for (const row of unread) {
    const typed = typeof pendingContext.get(row.message_id)?.notice === 'string';
    if (!row.has_external_origin || row.takeover_decided_at || typed || !row.body) break; // the renderer's hasBody rule: a null or empty body shows none, so none after it may
    bodies.set(row.message_id, row.body);
  }
  return bodies;
}

/**
 * V2: the ids whose body this launch's stdin brief shows (its rendered
 * `bodies=`, so the cap is respected) carry the launch token; that launch's
 * own busy mark receipts them (ops/endpoint_state_set.mjs). A Copilot wake stamps its
 * brief file's text. An argv or queue brief has no body, so nothing is stamped. Never a read.
 */
function stampBriefLaunch(db, { endpointId, prompt, launchToken }) {
  const ids = parseBodyMessageIds(prompt);
  if (ids.length === 0) return;
  db.prepare(`UPDATE deliveries SET brief_launch_token = ? WHERE endpoint_id = ? AND read_at IS NULL AND state != 'failed'
    AND message_id IN (SELECT value FROM json_each(?))`).run(launchToken, endpointId, JSON.stringify(ids));
}

// F33: a launch needs unread work that justifies it. A typed notice about
// work that is already closed never does on its own (ux F10); it rides the
// wake of real work behind it and is otherwise read at the next natural run.
function endpointHasWakingUnread(db, endpointId) {
  return Boolean(db.prepare(`SELECT 1 AS yes WHERE ${endpointHasWakingUnreadSql('?')}`).get(endpointId));
}

// Retirement itself never wakes a replacement, and neither does an owner
// exit. The next resumer pass may do so only after it sees an unread
// durable delivery and re-proves the exact custody fence in the transaction
// that writes the one wake. This covers a message that arrived while the old
// owner was alive — it was only enqueued (interactive custody, or a busy
// turn), so it had no chance to route through the ordinary resume path.
//
// Item 42 B/C adds two sources beside the terminated retirement: a dead
// interactive/unknown endpoint whose owner exit was observed, and a
// non_interactive endpoint that went idle because its owner exited mid-turn
// (a `codex exec` whose Stop never reached the daemon). adds a fourth
// (dead_headless_exit): see listener_owner_loss.mjs.
//
// Item 44's guarantees hold here as they do at routing time:
//   - a message that already has a resume request on ANY endpoint, or that
//     any endpoint has already read, never wakes a second one — a
//     principal-addressed message resumes at most one endpoint (a request that
//     ended only because its mail moved to a replacement does not count, there), and a reply
//     bound to its requester has its only row on that requester;
//   - an endpoint idle past the stale window (TIGHTBEAM_RESUME_STALE_AFTER_DAYS)
//     is never resumed, and neither is a delivery older than that window.
//     The owner reconciler leaves updated_at alone, so a process exit
//     cannot make an old session look recent.
// One synthesized request per (endpoint, message), ever: a terminal failure
// of that request stays durable retry-budget evidence.
function successorEligiblePredicate() {
  return `(${terminatedRetirementPredicate()})
    OR (${ownerExitedPredicate()})
    OR (e.state = 'idle' AND e.launch_mode = ?
        AND e.provider_session_id IS NOT NULL AND length(e.provider_session_id) > 0
        AND e.owner_process_exited_at IS NOT NULL
        AND e.owner_process_pid IS NOT NULL
        AND e.owner_process_generation = e.process_generation)
    OR (${DEAD_HEADLESS_EXIT_SQL})`;
}

function successorEligibleParams() {
  return Array(4).fill(RESUMER_LAUNCH_MODE);
}

function materializeSuccessorRequests(db, now, { staleAfterMs = DEFAULT_RESUME_STALE_AFTER_MS, logger = null } = {}) {
  const nowMs = Date.parse(now);
  const staleBefore = new Date(nowMs - staleAfterMs).toISOString();
  const endpointIds = db
    .prepare(
      // Driven by the few endpoints holding an eligible delivery, not a walk of every endpoint, and the
      // unread window is cut to deliveries whose endpoint could be eligible before the per-message checks run:
      // most unread mail waits on endpoints with no owner exit (a live or placeholder session), and each
      // of its copies cost two seeks to reject. The MATERIALIZED stage (unread_window) fixes that order, and it is a
      // loose index scan: `ep` walks the distinct endpoints holding unread mail, one seek each, then the endpoint test
      // runs, then only a survivor's window rows are read (endpoint_id = ?, created_at >= ?). Bridge endpoints
      // (launch_mode NULL, never read) hold most of the pile and cost one seek, not one row each. The walk costs one step per
      // endpoint holding any unread copy, of any age (stale mail is never read or deleted), so it grows with those endpoints,
      // not with the window. The window bound comes before the opt-in term: SQLite seeks on the first of two equal-cost
      // lower bounds, and a seek at '' reads a survivor's whole stale backlog. Same rows for any
      // data: `ep` lists every endpoint with an unread non-failed copy, and the join's own terms are the old stage's,
      // the endpoint test a conjunct of every branch of successorEligiblePredicate (dead, or idle with launch_mode = ?
      // and an owner exit; a provider session id); ELIGIBLE_SUCCESSOR_DELIVERY_SQL still runs on the staged rows in
      // full. Every deliveries term but the window start repeats deliveries_unread_endpoint_created's WHERE, which
      // opts the statement in (created_at >= '' holds for every row); no INDEXED BY. The stage's `?`s are staleBefore and
      // RESUMER_LAUNCH_MODE, as in the idle branch.
      `WITH RECURSIVE ep(id) AS (
          SELECT min(endpoint_id) FROM deliveries WHERE read_at IS NULL AND state != 'failed' AND created_at >= ''
          UNION ALL
          SELECT (SELECT min(endpoint_id) FROM deliveries WHERE read_at IS NULL AND state != 'failed' AND created_at >= '' AND endpoint_id > ep.id)
            FROM ep WHERE ep.id IS NOT NULL),
       unread_window AS MATERIALIZED (
          SELECT u.id, u.endpoint_id, u.message_id, u.state, u.read_at, u.created_at
            FROM ep JOIN endpoints c ON c.id = ep.id
            JOIN deliveries u ON u.endpoint_id = c.id AND u.read_at IS NULL AND u.state != 'failed' AND u.created_at >= ? AND u.created_at >= ''
           WHERE (c.state = 'dead' OR (c.state = 'idle' AND c.launch_mode = ? AND c.owner_process_exited_at IS NOT NULL))
             AND c.provider_session_id IS NOT NULL AND length(c.provider_session_id) > 0)
       SELECT e.id
         FROM endpoints e
        WHERE e.id IN (SELECT d.endpoint_id FROM unread_window d WHERE ${ELIGIBLE_SUCCESSOR_DELIVERY_SQL}) AND (${successorEligiblePredicate()})
          AND ${NOT_SUPERSEDED_ENDPOINT}
          AND ${endpointHasWakingUnreadSql('e.id')}
          AND NOT EXISTS (
            SELECT 1 FROM resume_requests active
             WHERE active.endpoint_id = e.id AND active.state IN ('pending', 'claimed')
          )
          AND (max(coalesce(julianday(e.updated_at), 0), coalesce(julianday(e.created_at), 0)) >= julianday(?) - 1.0 / 1440
               OR EXISTS (SELECT 1 FROM deliveries sw WHERE sw.endpoint_id = e.id AND sw.route_reason = 'scheduled.wake' AND sw.read_at IS NULL AND sw.state != 'failed'))`,
    ) // stale test: a minute wider than the exact JS check below (the authority); assumes Z-suffixed ISO times, as the daemon writes
    .all(staleBefore, RESUMER_LAUNCH_MODE, staleBefore, ...successorEligibleParams(), staleBefore).map((row) => row.id);
  for (const endpointId of endpointIds) {
    const outcome = withTransaction(db, () => {
      const endpoint = db
        .prepare(`SELECT e.id, e.principal_id, e.provider_session_id, e.authority_reference, e.state, e.launch_mode,
                         e.owner_process_exited_at, e.created_at, e.updated_at
                    FROM endpoints e
                   WHERE e.id = ? AND (${successorEligiblePredicate()}) AND ${NOT_SUPERSEDED_ENDPOINT}`)
        .get(endpointId, ...successorEligibleParams());
      if (!endpoint) return null;
      const active = db
        .prepare("SELECT 1 FROM resume_requests WHERE endpoint_id = ? AND state IN ('pending', 'claimed') LIMIT 1")
        .get(endpointId);
      if (active) return null;
      const lastActivityMs = Math.max(Date.parse(endpoint.updated_at) || 0, Date.parse(endpoint.created_at) || 0);
      if (nowMs - lastActivityMs > staleAfterMs && !hasUnreadScheduledWake(db, endpointId)) return { endpoint, decision: 'stale' };
      const delivery = db
        .prepare(
          `SELECT d.id AS delivery_id, d.message_id, m.conversation_id
             FROM deliveries d
             JOIN messages m ON m.id = d.message_id
            WHERE d.endpoint_id = ? AND ${ELIGIBLE_SUCCESSOR_DELIVERY_SQL}
            ORDER BY d.created_at ASC, d.id ASC
            LIMIT 1`,
        )
        .get(endpointId, staleBefore);
      if (!delivery) return { endpoint, decision: 'no_eligible_delivery' };
      const requestId = generateId('resume_request');
      const reason = endpoint.state === 'idle' ? 'endpoint_idle' : 'endpoint_dead';
      db.prepare(
        `INSERT INTO resume_requests
          (id, endpoint_id, principal_id, session_id, conversation_id, message_id, reason, authority_reference, state, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)`,
      ).run(
        requestId, endpoint.id, endpoint.principal_id, endpoint.provider_session_id,
        delivery.conversation_id, delivery.message_id, reason,
        endpoint.authority_reference, now, now,
      );
      return { endpoint, decision: 'materialized', requestId, messageId: delivery.message_id, deliveryId: delivery.delivery_id, reason };
    });
    if (!outcome) continue;
    // Decisions that change nothing repeat every tick while the unread row
    // waits; only a materialized wake is logged.
    if (outcome.decision === 'materialized') {
      logger?.info?.({
        event: 'resume_successor_materialized',
        params: {
          endpoint_id: outcome.endpoint.id,
          launch_mode: outcome.endpoint.launch_mode,
          endpoint_state: outcome.endpoint.state,
          message_id: outcome.messageId,
          delivery_id: outcome.deliveryId,
          reason: outcome.reason,
        },
        result: { resume_request_id: outcome.requestId, path: resumePathFor(outcome.endpoint), predicate_branch: successorBranchFor(outcome.endpoint, RESUMER_LAUNCH_MODE), owner_process_exited_at: outcome.endpoint.owner_process_exited_at },
        status: 'ok',
      });
    }
  }
}

// A memory bound on one SELECT, not capacity control: it caps how many
// rows a single query materialises and sits far above any real pending
// queue. It is not what limits a tick: the candidate loop stops at its wall-clock
// budget and the next tick resumes after the last candidate taken
// (resume_tick_budget.mjs), so a candidate the query returns can wait a tick.
const CANDIDATE_QUERY_LIMIT = 1000;

// The confirmation window for the SPAWN form. A cold start is strictly
// slower than resuming a session that already exists: the runtime has to
// boot, load its configuration, take a first turn, and explicitly receive
// its notified message. Measured cold `claude` starts to first receipt:
// 38.2s and 59.8s — at or over the shared
// 60s lease, so a HEALTHY spawn was being reaped as unconfirmed and
// respawned, and only the first of those sessions can adopt the
// placeholder (the rest register endpoints of their own). 180s is that
// worst measurement with 3x headroom, and still bounded: 8 attempts is
// ~24 minutes to terminal failure, not an unbounded wait. This is a
// parameter, not a policy — no new column, no retry mechanism of its own
// (plan Out-of-Bounds 7).
export const SPAWN_LEASE_MS = 180_000;

// A provider that refuses its credentials will refuse them again seconds
// later: every Claude resume in COE-2026-09-22 failed "Not logged in", and
// eight launches in ~20 seconds made each failure permanent. After an
// `authentication_failed` exit the next launch waits the delay for its
// attempt number; the launch after the last delay ends the sequence.
export const AUTH_RETRY_DELAYS_MS = Object.freeze([60_000, 300_000, 900_000, 3_600_000]);

// Item 48: an availability-takeover attempt that ends without receipt
// waits before the next one, doubling from 10 s to at most 5 min (about
// 15 min across the eight attempts). Without it a takeover whose child
// exits at once relaunched every 1 s tick: W4 saw eight concurrent
// `codex exec resume` launches in eight seconds, each exit 1.
export const TAKEOVER_RETRY_BASE_MS = 10_000;
export const TAKEOVER_RETRY_MAX_MS = 300_000;

export function takeoverRetryDelayMs(attempt) {
  if (!Number.isInteger(attempt) || attempt <= 0) return 0;
  return Math.min(TAKEOVER_RETRY_BASE_MS * 2 ** (attempt - 1), TAKEOVER_RETRY_MAX_MS);
}

// F28: the claim lease is the confirmation window, and receive authority for
// the message a child's brief names hangs on that claim staying held (the
// request must be `claimed`; see ops/message_receive.mjs). A child that is
// still running, typically replaying the turn that was killed, outlives the
// window without having failed to confirm, and reaping its claim re-queued
// the request beneath it: the child's own `agent receive` was refused
// `permission_denied` and a second launch delivered the message. While the
// daemon's own child for a claim is alive its lease is extended instead of
// reaped. The extension ends with the child (its exit releases the claim or
// backs it off by token), so the hold is exactly as bounded as the
// duplicate-start guard that already refuses any second launch beside it.
// Renewal starts when half the window remains, so an idle tick writes
// nothing and a write happens at most once per half window per child.
function holdClaimsOfLiveChildren(context, now) {
  const byEndpoint = liveResumeChildren.get(context);
  if (!byEndpoint) return;
  const nowMs = now.getTime();
  const select = context.db.prepare(
    `SELECT c.id, c.attempt_count, c.lease_expires_at FROM claims c JOIN resume_requests r ON r.id = c.resource_id
      WHERE c.resource_type = 'resume_request' AND c.resource_id = ? AND c.token = ?
        AND c.state = 'claimed' AND c.outcome IS NULL AND r.state = 'claimed'`,
  );
  for (const entries of byEndpoint.values()) {
    for (const entry of entries) {
      if (!entry.claimToken) continue;
      const claim = select.get(entry.requestId, entry.claimToken);
      if (!claim || Date.parse(claim.lease_expires_at) - nowMs > entry.windowMs / 2) continue;
      const leaseExpiresAt = new Date(nowMs + entry.windowMs).toISOString();
      const held = context.db
        .prepare("UPDATE claims SET lease_expires_at = ? WHERE id = ? AND state = 'claimed' AND outcome IS NULL")
        .run(leaseExpiresAt, claim.id);
      if (held.changes === 0) continue;
      entry.held = true;
      context.logger?.info({
        event: 'resume_claim_held_for_live_child',
        params: { resume_request_id: entry.requestId, endpoint_id: entry.endpointId, runtime: entry.runtime, request_reason: entry.reason },
        result: {
          decision: 'lease_extended',
          pid: entry.pid,
          attempt: claim.attempt_count,
          in_flight_age_ms: Math.max(0, nowMs - entry.startedAtMs),
          previous_lease_expires_at: claim.lease_expires_at,
          lease_expires_at: leaseExpiresAt,
        },
        status: 'ok',
      });
    }
  }
}

// The hold lasts exactly as long as the child. A child that exits without
// having read its message (and whose failure handling below does not already
// settle the claim) leaves the claim where the lapse during its life would
// have: expired now, so the next tick re-queues the request at once instead
// of waiting out a window nothing is running in.
function endClaimHold(context, entry, at) {
  if (!entry.held) return;
  try {
    const ended = context.db
      .prepare("UPDATE claims SET lease_expires_at = ? WHERE resource_type = 'resume_request' AND resource_id = ? AND token = ? AND state = 'claimed' AND outcome IS NULL AND lease_expires_at > ?")
      .run(at.toISOString(), entry.requestId, entry.claimToken, at.toISOString());
    context.logger?.info({
      event: 'resume_claim_hold_ended',
      params: { resume_request_id: entry.requestId, endpoint_id: entry.endpointId, runtime: entry.runtime },
      result: { pid: entry.pid, claim_expired_at_exit: ended.changes > 0 },
      status: 'ok',
    });
  } catch (err) {
    context.logger?.error({
      event: 'resume_claim_hold_end_failed',
      params: { resume_request_id: entry.requestId, endpoint_id: entry.endpointId },
      result: { message: err.message, stack: err.stack },
      status: 'error',
    });
  }
}

// ---------------------------------------------------------------------
// F34: sessions a managed Codex app-server hosts
// ---------------------------------------------------------------------
//
// Codex 0.161+ runs a TUI's thread inside a managed app-server that outlives
// the TUI and keeps the thread's writer lock. A second writer
// (`codex exec resume`) is refused by Codex, correctly. So while a live
// process hosts the thread:
//
//   - an ordinary resume is delivered THROUGH the app-server (`codex queue`,
//     buildHostedQueueInvocation): the same session, its own hooks, the
//     exact receive, no second writer. The claim is held while the queued
//     turn is pending (settleHostedQueues), not spent on every lease window;
//   - an availability takeover is never launched (its successor protocol
//     needs a fresh process registering under a rotated owner token), and the
//     listener reconciler decides one for a Codex session only when the lock
//     reads "not hosted" twice in a row, the second time immediately before
//     it rotates the owner token (an app-server that takes the thread between
//     the reads would find its turn's hooks fenced out), so otherwise the
//     message waits for the hosted session's own tool boundary or Stop, or
//     for the owner-exit route, which re-probes here;
//   - when the lock cannot be read (host unknown) nothing is launched or
//     queued and nothing is spent: the request waits unclaimed and the probe
//     is retried with a growing pause (HOST_UNKNOWN_RECHECK_MAX_MS). A probe
//     that stays unanswerable for HOST_UNKNOWN_WINDOW_MS ends the request
//     visibly (`codex_host_unknown`), but never on a cached answer: at the
//     deadline the lock is read afresh, and only a fresh unknown ends it (a
//     host that became readable in the last pause is delivered to as usual);
//   - a launch Codex refuses anyway ("already has an active writer": the
//     lock was unreadable, or the app-server loaded the thread a moment
//     ago) is not a failure of the session: the attempt is handed back and
//     the request re-evaluated after a growing pause, never exhausted;
//   - a `codex queue` the app-server refuses is handed back the same way, but
//     HOSTED_QUEUE_REFUSAL_LIMIT "No active session" refusals end the request
//     visibly (`codex_queue_refused`: another app, such as an IDE, holds the
//     thread). Only that classified refusal counts toward the limit. Any other
//     queue failure (a reset connection, a permission error) stays retryable
//     under its own bound: HOSTED_QUEUE_FAILURE_WINDOW_MS of such failures
//     since the last accepted queue ends the request as `codex_queue_failed`;
//
// A request ended on purpose here (endHostedRequest) fails through the
// launch-failure path: tracked work marks its root needs_attention, an
// untracked message shows in `agent threads`, and in both the delivery stays
// unread for the session's next natural run.
//
// Every decision is a structured event; the hosted check is cached for a few
// seconds so a deferral never runs lsof on every 1 s tick.
export const HOSTED_QUEUE_VEHICLE = 'app_server_queue';
export const HOST_RECHECK_MS = 5_000;
// A queued prompt that has not produced a receipt for this long is given up on
// (the attempt is spent and the request re-evaluated). Generous: the queued turn
// waits behind whatever the app-server is running, which can be a long command.
export const HOSTED_QUEUE_HOLD_MS = 30 * 60_000;
// How long a Codex writer-conflict stays evidence that a thread is hosted
// when the lock cannot be read.
const HOSTED_EVIDENCE_MS = 10 * 60_000;
export const HOSTED_CONFLICT_HOLD_BASE_MS = 15_000;
export const HOSTED_CONFLICT_HOLD_MAX_MS = 300_000;
// An unreadable lock is "unknown", never permission to launch. The request
// waits (nothing claimed, nothing spent) and the probe is retried with a
// growing pause. If the probe stays unanswerable for this long without one
// readable answer, the request ends visibly instead of waiting in silence.
// Ten minutes: far past a loaded machine or a restarting lsof, the same
// span HOSTED_EVIDENCE_MS already trusts a writer-conflict as evidence for,
// and still short enough that a requester hears of it in the same sitting.
export const HOST_UNKNOWN_WINDOW_MS = 10 * 60_000;
export const HOST_UNKNOWN_RECHECK_MAX_MS = 60_000;
// A queue the app-server refuses is retried with the writer-conflict pause
// (15, 30, 60, 120, 240 s). The sixth consecutive refusal (about 8 minutes in)
// is not transient: a thread an IDE or pane hosts over stdio answers
// "No active session" to `codex queue` for as long as it stays open, and
// retrying every five minutes forever is silence. An accepted queue starts
// the count over. Only the classified refusal counts: an unrelated failure
// (a reset connection, a permission error) says nothing about who holds the
// thread.
export const HOSTED_QUEUE_REFUSAL_LIMIT = 6;
// Unclassified queue failures are retried with the same pause, under their own
// bound: this long since the first one since the last accepted queue (or since
// the host last read as not hosted) ends the request as `codex_queue_failed`.
// Thirty minutes: the same span a queued prompt is given to produce a receipt
// (HOSTED_QUEUE_HOLD_MS), long enough to outlast a restarting app-server.
export const HOSTED_QUEUE_FAILURE_WINDOW_MS = 30 * 60_000;

function contextMap(weak, context) {
  let map = weak.get(context);
  if (!map) {
    map = new Map();
    weak.set(context, map);
  }
  return map;
}

const hostObservations = new WeakMap();
const writerConflictEvidence = new WeakMap();
const writerConflictStreaks = new WeakMap();
const loggedHostedDeferrals = new WeakMap();
// When each request's host probe first went unanswerable without a readable
// answer since, how many "No active session" queue refusals each has had, and
// when its first unclassified queue failure was. The last two start over with
// an accepted queue or a host that reads as not hosted. In memory by design,
// like the writer-conflict evidence: a daemon restart starts them over, which
// only ever delays the visible ending and never permits a launch.
const unknownHostSince = new WeakMap();
const queueRefusalStreaks = new WeakMap();
const queueFailureSince = new WeakMap();

function resetQueueFailureCounters(context, requestId) {
  queueRefusalStreaks.get(context)?.delete(requestId);
  queueFailureSince.get(context)?.delete(requestId);
}

export function hostedConflictDelayMs(streak) {
  if (!Number.isInteger(streak) || streak <= 0) return HOSTED_CONFLICT_HOLD_BASE_MS;
  return Math.min(HOSTED_CONFLICT_HOLD_BASE_MS * 2 ** (streak - 1), HOSTED_CONFLICT_HOLD_MAX_MS);
}

/**
 * Whether a live process hosts this request's session, cached for
 * HOST_RECHECK_MS (longer while the lock stays unreadable; `fresh` skips the
 * cache). An unreadable lock plus a recent writer conflict from Codex itself
 * counts as hosted: the provider already said so.
 */
function observeHostedSession(context, { request, observeThreadHost, nowMs, fresh = false }) {
  const cache = contextMap(hostObservations, context);
  const cached = cache.get(request.session_id);
  // `fresh` asks for a probe now, whatever the pause says; an answer taken in
  // this very pass is as fresh as one can be.
  const reusable = cached && nowMs - cached.atMs >= 0 && (fresh ? cached.atMs === nowMs : nowMs - cached.atMs < hostRecheckMs(cached.unanswered));
  if (reusable) return cached.host;
  let host;
  try {
    host = observeThreadHost({ sessionId: request.session_id });
  } catch (error) {
    host = { hosted: null, reason: 'observation_error', error: error.message };
  }
  if (isHostProbePending(host)) return host; // no answer yet: not cached, not "unanswered"
  // Consecutive unanswerable probes of this session: the re-probe backs off
  // (5, 10, 20, 40, then every 60 s) instead of running lsof every 5 s for
  // as long as the window lasts.
  const unanswered = host.hosted === null ? (cached?.unanswered ?? 0) + 1 : 0;
  if (host.hosted === null) {
    const conflictAtMs = contextMap(writerConflictEvidence, context).get(request.endpoint_id);
    if (conflictAtMs !== undefined && nowMs - conflictAtMs >= 0 && nowMs - conflictAtMs < HOSTED_EVIDENCE_MS) {
      host = { ...host, hosted: true, reason: 'recent_writer_conflict' };
    }
  }
  cache.set(request.session_id, { atMs: nowMs, host, unanswered });
  return host;
}

function hostRecheckMs(unanswered) {
  if (!Number.isInteger(unanswered) || unanswered <= 0) return HOST_RECHECK_MS;
  return Math.min(HOST_RECHECK_MS * 2 ** (unanswered - 1), HOST_UNKNOWN_RECHECK_MAX_MS);
}

// When this request's host probe first went unanswerable, remembered until a
// readable answer arrives.
function unknownSinceFor(context, request, nowMs) {
  const since = contextMap(unknownHostSince, context);
  if (!since.has(request.id) && !request.pending) since.set(request.id, nowMs); // a pending probe does not start the window
  return since.get(request.id) ?? nowMs;
}

function noteWriterConflict(context, request, nowMs) {
  contextMap(writerConflictEvidence, context).set(request.endpoint_id, nowMs);
  contextMap(hostObservations, context).delete(request.session_id);
  const streaks = contextMap(writerConflictStreaks, context);
  const streak = (streaks.get(request.id) ?? 0) + 1;
  streaks.set(request.id, streak);
  return streak;
}

// A deferral repeats every pass while it lasts; it logs once per distinct
// (request, decision).
function logHostedDeferral(context, request, host, decision) {
  const logged = contextMap(loggedHostedDeferrals, context);
  if (logged.get(request.id) === decision) return;
  logged.set(request.id, decision);
  context.logger?.info({
    event: 'resume.hosted_session',
    params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason },
    result: { decision, hosted: host.hosted, reason: host.reason, ...(host.holder_pids ? { holder_pids: host.holder_pids } : {}) },
    status: 'ok',
  });
}

/**
 * Hands one live launch's attempt back and holds its claim until `delayMs`
 * has passed: the claim lapses into `pending` with the attempt count it had
 * before this launch, so nothing was spent. Only the live launch's own
 * still-unsettled claim is decided, so a late second event changes nothing.
 */
function holdUnspentAttempt(db, { requestId, token, now = new Date(), delayMs, outcome }) {
  return withTransaction(db, () => {
    const row = db.prepare(
      `SELECT c.* FROM claims c JOIN resume_requests r ON r.id = c.resource_id
        WHERE c.resource_type = 'resume_request' AND c.resource_id = ? AND c.token = ?
          AND c.state = 'claimed' AND c.outcome IS NULL AND r.state = 'claimed'`,
    ).get(requestId, token);
    if (!row) return null;
    const retryAt = new Date(now.getTime() + delayMs).toISOString();
    db.prepare('UPDATE claims SET lease_expires_at = ?, outcome = ?, attempt_count = MAX(attempt_count - 1, 0) WHERE id = ?').run(retryAt, outcome, row.id);
    return { attempt: Math.max(row.attempt_count - 1, 0), delay_ms: delayMs, retry_at: retryAt };
  });
}

/**
 * A takeover request whose endpoint no longer holds its handoff token. Only
 * the live claim's own request is decided. The claim is released with its
 * attempt handed back, then the request is converted to the successor reason
 * the owner exit would have synthesized when the endpoint is still resumable
 * the ordinary way, and otherwise retired (failed, `handoff_moved`, no
 * attention: the message is unread, not failed).
 */
function settleMovedTakeover(db, { request, token, now }) {
  return withTransaction(db, () => {
    const row = db.prepare(
      `SELECT c.* FROM claims c JOIN resume_requests r ON r.id = c.resource_id
        WHERE c.resource_type = 'resume_request' AND c.resource_id = ? AND c.token = ?
          AND c.state = 'claimed' AND c.outcome IS NULL AND r.state = 'claimed' AND r.reason = 'availability_takeover'`,
    ).get(request.id, token);
    if (!row) return { decision: 'stale' };
    db.prepare("UPDATE claims SET state = 'released', outcome = 'handoff_moved', released_at = ?, attempt_count = MAX(attempt_count - 1, 0) WHERE id = ?")
      .run(now.toISOString(), row.id);
    const endpoint = db.prepare('SELECT state FROM endpoints WHERE id = ?').get(request.endpoint_id);
    const ordinary = endpoint?.state === 'idle' ? 'endpoint_idle' : 'endpoint_dead';
    db.prepare("UPDATE resume_requests SET reason = ?, state = 'pending', updated_at = ? WHERE id = ?").run(ordinary, now.toISOString(), request.id);
    if (isResumerEligibleEndpoint(db, request.endpoint_id, request.id)) return { decision: 'converted', reason: ordinary };
    db.prepare(
      "UPDATE resume_requests SET reason = 'availability_takeover', state = 'failed', replacement_failure_reason = ?, updated_at = ? WHERE id = ?",
    ).run('handoff_moved', now.toISOString(), request.id);
    return { decision: 'retired' };
  });
}

function expireClaimNow(db, entry, at) {
  db.prepare("UPDATE claims SET lease_expires_at = ? WHERE resource_type = 'resume_request' AND resource_id = ? AND token = ? AND state = 'claimed' AND outcome IS NULL AND lease_expires_at > ?")
    .run(at.toISOString(), entry.requestId, entry.claimToken, at.toISOString());
}

/**
 * Settles every queued prompt this daemon has handed to an app-server. The
 * claim stays held (holdClaimsOfLiveChildren extends it) exactly while the
 * prompt may still run: until the request is no longer claimed (the receipt
 * completed it), the hold is old, or the app-server let go of the thread.
 * Unknown hosting keeps the hold: a prompt that may still be pending is never
 * raced by a second writer.
 */
function settleHostedQueues(context, { now, observeThreadHost }) {
  const byEndpoint = liveResumeChildren.get(context);
  if (!byEndpoint) return;
  const nowMs = now.getTime();
  for (const entries of [...byEndpoint.values()]) {
    for (const entry of [...entries]) {
      if (!entry.hostedQueue) continue;
      const settle = (reason, { expire = false } = {}) => {
        entry.untrack();
        if (expire) expireClaimNow(context.db, entry, now);
        context.logger?.info({
          event: 'resume_hosted_queue_settled',
          params: { resume_request_id: entry.requestId, endpoint_id: entry.endpointId, runtime: entry.runtime },
          result: { reason, held_ms: Math.max(0, nowMs - entry.hostedQueue.queuedAtMs), claim_released: expire },
          status: 'ok',
        });
      };
      const request = context.db.prepare('SELECT state, session_id FROM resume_requests WHERE id = ?').get(entry.requestId);
      if (!request || request.state !== 'claimed') {
        settle(`request_${request?.state ?? 'gone'}`);
        continue;
      }
      if (nowMs - entry.hostedQueue.queuedAtMs >= HOSTED_QUEUE_HOLD_MS) {
        settle('hold_expired', { expire: true });
        continue;
      }
      const host = observeHostedSession(context, { request: { id: entry.requestId, endpoint_id: entry.endpointId, session_id: entry.sessionId }, observeThreadHost, nowMs });
      if (host.hosted === false) settle('host_released', { expire: true });
    }
  }
}

// The last deferral logged per request, so a deferral that lasts many 1 s
// passes logs once, when it starts or its in-flight child changes.
const loggedChildDeferrals = new WeakMap();

function logTakeoverRelaunchDecision(context, { request, decision, attempt = null, ...result }) {
  context.logger?.info({
    event: 'availability_takeover_relaunch_decision',
    params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, ...(attempt === null ? {} : { attempt }) },
    result: { decision, ...result },
    status: 'ok',
  });
}

function deferForLiveChild(context, request, inFlight, now) {
  let logged = loggedChildDeferrals.get(context);
  if (!logged) {
    logged = new Map();
    loggedChildDeferrals.set(context, logged);
  }
  if (logged.get(request.id) === inFlight) return;
  logged.set(request.id, inFlight);
  const inFlightResult = {
    decision: 'deferred_in_flight',
    in_flight_request_id: inFlight.requestId,
    in_flight_reason: inFlight.reason,
    in_flight_pid: inFlight.pid,
    in_flight_age_ms: Math.max(0, now.getTime() - inFlight.startedAtMs),
  };
  if (request.reason === 'availability_takeover') {
    const { decision, ...result } = inFlightResult;
    logTakeoverRelaunchDecision(context, { request, decision, ...result });
    return;
  }
  context.logger?.info({
    event: 'resume.duplicate_start_guard',
    params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason, session_bound: Boolean(request.session_id) },
    result: inFlightResult,
    status: 'ok',
  });
}

function forgetDeferral(context, requestId) {
  loggedChildDeferrals.get(context)?.delete(requestId);
}

// A captured stdout larger than this is trimmed on the next tick.
export const CHILD_OUTPUT_TRIM_BYTES = 4 * 1024 * 1024;

/**
 * Resumer settings, from the environment. One knob:
 *
 *   TIGHTBEAM_RESUME_LEASE_MS  the confirmation window, i.e. how long a
 *                              resumed or spawned session has to come
 *                              back and read its message before the claim
 *                              lapses and the attempt is retried. Set, it
 *                              is the exact window for BOTH forms — an
 *                              operator asking for a window gets the one
 *                              asked for. Unset, each form takes its own
 *                              default: the shared 60s claim lease for a
 *                              resume, SPAWN_LEASE_MS for a cold start.
 *
 * A window is a parameter. There is deliberately no mode here: the
 * resumer is required behavior, so no environment value turns it off and
 * none caps how much of the queue a pass may execute (plan Out-of-Bounds
 * 1 «capacity control» and 8 «feature flags»). A test that must not start
 * a real runtime constructs a daemon without a resumer instead — see
 * `withResumer` in src/daemon/daemon.mjs.
 */
export function resolveResumerSettings(env = process.env) {
  const leaseRaw = Number.parseInt(env.TIGHTBEAM_RESUME_LEASE_MS ?? '', 10);
  const override = Number.isInteger(leaseRaw) && leaseRaw > 0 ? resolveLeaseMs(leaseRaw) : null;
  return { leaseMs: override ?? DEFAULT_LEASE_MS, spawnLeaseMs: override ?? SPAWN_LEASE_MS, tickMs: RESUME_TICK_MS };
}

/**
 * The first input of a resumed or freshly spawned session: the exact
 * notification block a running session gets at a tool boundary
 * (src/cli/arrival_notification.mjs), built from the same notification
 * context the daemon returns to hooks. A body is in it only when the caller
 * passes `bodies` (id -> body, user-origin mail: briefBodies), and the caller
 * does that only for a brief that travels on the run host's stdin: a body in
 * an argument vector would put untrusted content in a process listing. Every
 * other brief is bodyless, and the session explicitly receives the exact
 * notified message, which is also what completes the request.
 *
 * `pendingContext` (Map<messageId, notificationContext>) supplies each entry's
 * sender, subject, thread, offer and work lines; an id with no context keeps
 * the bare block. The prefix is the renderer's default, the same installed
 * front door the live hook uses, so the two arrivals match byte for byte. A
 * caller whose live hook states a session binding (Copilot) passes its `prefix`.
 */
export function resumeBrief({ messageId, messageIds = [messageId], externalMessageIds = new Set(), pendingContext = new Map(), bodies = new Map(), prefix }) {
  return renderNotification(
    messageIds.map((id) => ({ ...pendingContext.get(id), message_id: id, has_external_origin: externalMessageIds.has(id), ...(bodies.has(id) ? { body: bodies.get(id) } : {}) })),
    { prefix },
  );
}

/**
 * The command and argument vector for one resume request, built from ONE
 * immutable registry record, or null when the record is missing or not a
 * daemon-strategy record (external runtimes are never daemon-spawned).
 *
 * A request with a session id resumes it; a request without one is Case
 * D(b) — an app-registered target with no session behind it — and takes
 * the spawn vector instead. Everything except the session id (resume
 * form) or the generated brief (spawn form) is template text from the
 * record; the slots substitute whole-element only, exactly where the
 * template carries '{sessionId}' / '{prompt}'.
 */
export function buildChildInvocation({ record, sessionId, messageId, messageIds = [messageId], academyAgentName = null, externalMessageIds = new Set(), pendingContext = new Map(), bodies = new Map(), debugFile = null, briefLead = '' }) {
  if (!record || record.resumeStrategy !== 'daemon') return null;
  // A brief on stdin shows user bodies on every runtime; the launch's own busy mark (its first
  // UserPromptSubmit pass, which every adapter must send with TIGHTBEAM_LAUNCH_TOKEN) receipts them.
  // An argv brief never has one: it would put untrusted text in a process listing.
  const argvBrief = briefLead + resumeBrief({ messageId, messageIds, externalMessageIds, pendingContext });
  const brief = bodies.size > 0 ? briefLead + resumeBrief({ messageId, messageIds, externalMessageIds, pendingContext, bodies }) : argvBrief;
  // Only Claude takes --debug-file; under a launcher wrapper it follows `--` to claude. Both wake forms carry it, so either form's startup can be timed.
  const debug = record.id === 'claude-code' && debugFile ? ['--debug-file', debugFile] : [];
  if (typeof sessionId === 'string' && sessionId.length > 0) {
    const runtimeArgs = [...record.resumeArgsTemplate.map((element) => (element === '{sessionId}' ? sessionId : element)), ...debug];
    return hostedForRunHost(record, { sessionId, resume: true }, {
      form: 'resume',
      ...launchCommand(record, academyAgentName, runtimeArgs),
      prompt: brief,
      debugFile: debug.length > 0 ? debugFile : null,
    });
  }
  // A hosted spawn names its session up front, so the run host's socket path is known before the run registers.
  const mintedSessionId = record.id === 'claude-code' ? randomUUID() : null;
  const spawnArgs = [...record.spawnArgsTemplate.map((element) => (element === '{prompt}' ? argvBrief : element === '{sessionId}' ? mintedSessionId : element)), ...debug];
  return hostedForRunHost(record, { sessionId: mintedSessionId, resume: false }, {
    form: 'spawn',
    ...launchCommand(record, academyAgentName, spawnArgs),
    prompt: record.spawnArgsTemplate.includes('{prompt}') ? null : brief,
    debugFile: debug.length > 0 ? debugFile : null,
  });
}

const RUN_HOST = fileURLToPath(new URL('../cli/run_host.mjs', import.meta.url));

// The run host flags per hosted runtime. A Codex thread takes its policy from
// the launch: resumer runs keep the bypass `codex exec
// --dangerously-bypass-approvals-and-sandbox` gave them (never-wait 5.2).
const RUN_HOST_RUNTIME_ARGS = {
  'claude-code': ['--runtime', 'claude'],
  codex: ['--runtime', 'codex', '--approval-policy', 'never', '--sandbox', 'danger-full-access'],
};

// never-wait 2.3.1: the run host owns the agent's stdin and is outermost, so
// the original command (launch wrapper included) follows `--`. A Codex spawn
// has no session yet: the run host learns the thread id from the app-server.
function hostedForRunHost(record, { sessionId, resume }, invocation) {
  const runtimeArgs = RUN_HOST_RUNTIME_ARGS[record.id];
  if (!runtimeArgs) return invocation;
  return {
    ...invocation,
    command: process.execPath,
    args: [RUN_HOST, ...runtimeArgs, ...(sessionId ? ['--session', sessionId] : []), ...(resume ? ['--resume', sessionId] : []), '--', invocation.command, ...invocation.args],
  };
}

// Only well-formed, daemon-minted ids may be spliced into an argument vector.
const QUEUE_MESSAGE_ID = WAKE_MESSAGE_ID;
const QUEUE_SESSION_ID = /^[0-9A-Za-z][0-9A-Za-z._-]{0,127}$/;

/**
 * F34: the vehicle for a Codex session a managed app-server hosts. `codex
 * queue --thread <id> --message <brief>` hands the same bodyless resume
 * brief (a body never rides an argument vector) to that app-server, which runs it as the next turn of the SAME
 * session (after the turn in progress, if any): one writer, the session's
 * own hooks, the ordinary exact receive. The argv is the record's template
 * with the session and the brief substituted whole-element, like every other
 * launch. The brief is the same full notification as spawn and resume, sender
 * and subject included: the spawn form already puts them on argv, which shows
 * in a process listing, and the notification never holds a message body. null
 * when the runtime has no app-server queue or an id could not be trusted in argv.
 */
export function buildHostedQueueInvocation({ record, sessionId, messageIds, externalMessageIds = new Set(), pendingContext = new Map() }) {
  if (!record || record.resumeStrategy !== 'daemon' || !Array.isArray(record.hostedQueueArgsTemplate)) return null;
  if (typeof sessionId !== 'string' || !QUEUE_SESSION_ID.test(sessionId)) return null;
  if (!Array.isArray(messageIds) || messageIds.length === 0 || !messageIds.every((id) => typeof id === 'string' && QUEUE_MESSAGE_ID.test(id))) return null;
  const prompt = resumeBrief({ messageId: messageIds[0], messageIds, externalMessageIds, pendingContext });
  return {
    form: 'resume',
    vehicle: HOSTED_QUEUE_VEHICLE,
    command: record.command,
    args: record.hostedQueueArgsTemplate.map((element) => (element === '{sessionId}' ? sessionId : element === '{prompt}' ? prompt : element)),
    prompt: null,
    debugFile: null,
  };
}

/**
 * The working directory for a child: the request's `authority_reference`
 * when it is an absolute path that still exists (it is the only place a
 * working directory exists in Tightbeam), otherwise null. There is no
 * fallback to the daemon's own cwd: a moved worktree must refuse the resume
 * (REFUSAL_CWD_NOT_FOUND), not start the session somewhere else.
 */
function existingChildCwd(authorityReference) {
  if (typeof authorityReference !== 'string' || !path.isAbsolute(authorityReference)) return null;
  try {
    return fs.statSync(authorityReference).isDirectory() ? authorityReference : null;
  } catch {
    return null;
  }
}

/**
 * The ownership token for ONE launch. Two launches of one endpoint made
 * before either registered predict the same process generation and read
 * the same owner epoch, so only a value minted per launch can tell their
 * evidence apart (schema v12). It is a nonce, not a row id: nothing looks
 * it up, the only operation on it is equality against what the endpoint
 * row records.
 */
function mintLaunchToken() {
  return randomBytes(16).toString('hex');
}

function childEnv(context, launchToken, { placeholderEndpointId = null, principalRef = null } = {}) {
  const { stateRoot } = context;
  // Also covers a daemon that an older client or another starter launched with its own session env.
  // Whoever started the daemon, a woken run gets the daemon env: the daemon PATH, never the starter's
  // PATH or npm run env.
  const env = { ...wokenRunEnv(process.env, stateRoot), TIGHTBEAM_LAUNCH_MODE: 'non_interactive' };
  // A headless run shows no one a diff, but in bypass mode Claude Code
  // git-snapshots the cwd before each Bash call (18-105 s live in a large untracked tree).
  env.CLAUDE_CODE_BASH_EDIT_DIFF = '0';
  if (stateRoot) env.TIGHTBEAM_STATE_ROOT = stateRoot;
  // How the child learns WHICH launch it is. Its SessionStart hook
  // forwards this to endpoint.register (src/cli/hook_commands.mjs), whose
  // stamping seams record it as the row's current owner — the fact this
  // launch's own death evidence is later checked against.
  if (launchToken) env.TIGHTBEAM_LAUNCH_TOKEN = launchToken;
  // A cold start names the exact placeholder it was launched for, so its
  // SessionStart adopts that row and never a concurrent sibling placeholder
  // of the same principal (endpoint_register.mjs exact adoption).
  if (placeholderEndpointId) env.TIGHTBEAM_PLACEHOLDER_ENDPOINT_ID = placeholderEndpointId;
  if (principalRef) env.TIGHTBEAM_PRINCIPAL_REF = principalRef; // an Academy endpoint keeps the principal it was made with, whatever runtime its session is on
  return env;
}

function logEndpointLaunchCoalesced(logger, { endpointId, queuedRequestId, activeRequestId, leaseExpiresAt }) {
  logger?.debug({
    event: '[🪳 TEMP resumer-endpoint-double-dispatch] resume_endpoint_launch_coalesced',
    endpoint_id: endpointId,
    queued_request_id: queuedRequestId,
    active_request_id: activeRequestId,
    lease_expires_at: leaseExpiresAt,
  });
}

/**
 * Terminal failure for a resume request: releases the claim this attempt
 * holds and records `failed`. This is `resume.fail`'s
 * `retryable: false` path applied from inside the daemon — the same two
 * row writes, without a round trip the daemon would only make to itself.
 */
function recoveryRoot(db, request) {
  try {
    const rootId = validateRecoveryContextState(db, request.created_by_app_id, {
      original_session_id: request.session_id,
      failure_reason: request.replacement_failure_reason,
      conversation_id: request.conversation_id,
      message_id: request.message_id,
      principal_id: request.principal_id,
    }, { allowUnboundReplacement: true });
    return db.prepare('SELECT id, conversation_id FROM obligations WHERE id = ?').get(rootId);
  } catch {
    return null;
  }
}

function markRecoveryIncomplete(db, request, now) {
  db.prepare(
    `UPDATE resume_requests
        SET recovery_mode = 'exact_resume', replacement_failure_reason = 'context_incomplete', updated_at = ?
      WHERE id = ?`,
  ).run(now, request.id);
  markRootAttention(db, request, { source: 'recovery.context_incomplete', now });
}

// The open root this request's message opened, marked so the requester sees
// needs_attention (the existing root_attention path).
function markRootAttention(db, request, { source, now }) {
  const root = db
    .prepare(
      `SELECT root.id
         FROM obligations root
         JOIN message_effects opening ON opening.obligation_id = root.id AND opening.effect = 'open'
        WHERE root.role = 'root' AND root.status = 'open' AND root.conversation_id = ? AND opening.message_id = ?
        LIMIT 1`,
    )
    .get(request.conversation_id, request.message_id);
  if (!root) return null;
  db.prepare(
    `INSERT INTO root_attention (root_obligation_id, stop_block_count, attention_source, first_marked_at, last_block_at, updated_at)
     VALUES (?, 1, ?, ?, ?, ?)
     ON CONFLICT(root_obligation_id) DO UPDATE SET attention_source = excluded.attention_source, last_block_at = excluded.last_block_at, updated_at = excluded.updated_at`,
  ).run(root.id, source, now, now, now);
  return root.id;
}

/**
 * Creates the only permitted cold replacement: a new sessionless endpoint
 * and one resume request, after a daemon-observed terminal failure of an
 * exact stored provider session.  The original root remains untouched; the
 * new session receives its context from recovery.context at SessionStart.
 */
function admitReplacement(db, { requestId, now, logger }) {
  const request = db
    .prepare(
      `SELECT r.*, e.runtime, e.launch_mode, e.created_by_app_id
         FROM resume_requests r JOIN endpoints e ON e.id = r.endpoint_id
        WHERE r.id = ?`,
    )
    .get(requestId);
  const eligible = !(
    !request ||
    request.state !== 'failed' ||
    typeof request.session_id !== 'string' ||
    request.session_id.length === 0 ||
    request.recovery_mode === 'replacement' ||
    request.replacement_endpoint_id !== null ||
    request.replacement_failure_reason !== EXACT_SESSION_UNAVAILABLE ||
    endpointSuperseded(db, request.endpoint_id) ||
    retireAbandonedRequest(db, { request, now, logger }) // An abandoned message never seeds a replacement
  );
  const root = eligible ? recoveryRoot(db, request) : null;
  if (!root) {
    if (eligible) markRecoveryIncomplete(db, request, now);
    return null;
  }
  const endpointId = generateId('endpoint');
  const replacementId = generateId('resume_request');
  db.prepare(
    `INSERT INTO endpoints
      (id, principal_id, authority_name, provider_session_id, state, runtime, launch_mode, authority_reference, academy_agent_name, academy_permission_mode, created_by_app_id, created_at, updated_at)
     SELECT ?, principal_id, authority_name, NULL, 'dead', runtime, launch_mode, authority_reference, academy_agent_name, academy_permission_mode, created_by_app_id, ?, ?
       FROM endpoints WHERE id = ?`,
  ).run(endpointId, now, now, request.endpoint_id);
  // retireAbandonedRequest asked the same scope question first, so a null here cannot happen; if it ever did, drop the half-built replacement rather than throw on a daemon tick.
  const superseded = routeExistingMessage(db, { messageId: request.message_id, endpointId, subjectId: request.endpoint_id, routeReason: RECOVERY_REPLACEMENT_ROUTE_REASON, sourceObligationId: root.id, now }) === null ? null : seedReplacement(db, { request, endpointId, replacementId, now });
  if (superseded === null) db.prepare('DELETE FROM endpoints WHERE id = ?').run(endpointId);
  return superseded && { replacementId, endpointId, ...superseded };
}

export function seedReplacement(db, { request, endpointId, replacementId, now }) {
  db.prepare(
    `INSERT INTO resume_requests
      (id, endpoint_id, principal_id, session_id, conversation_id, message_id, reason, authority_reference, state, created_at, updated_at, recovery_mode, replacement_for_request_id)
     VALUES (?, ?, ?, NULL, ?, ?, 'recovery_replacement', ?, 'pending', ?, ?, 'replacement', ?)`,
  ).run(replacementId, endpointId, request.principal_id, request.conversation_id, request.message_id, request.authority_reference, now, now, request.id);
  db.prepare(
    `UPDATE resume_requests
        SET recovery_mode = 'exact_resume', replacement_endpoint_id = ?, updated_at = ?
      WHERE id = ? AND replacement_endpoint_id IS NULL`,
  ).run(endpointId, now, request.id);
  return supersedePredecessorWork(db, { request, replacementEndpointId: endpointId, now });
}

function endpointSuperseded(db, endpointId) {
  return Boolean(db.prepare('SELECT 1 FROM resume_requests WHERE endpoint_id = ? AND replacement_endpoint_id IS NOT NULL LIMIT 1').get(endpointId));
}

// The predecessor is unresumable from here on, so its other active wakes end
// now, availability takeovers included (an active sibling would relaunch it
// and admit a second replacement; a takeover would wait forever, since no
// superseded endpoint is ever a candidate), and a takeover_pending
// predecessor is dead. Its unread deliveries move to the replacement, which
// adopts its threads (plan §2.2) and is briefed with them at launch; a
// claimed one is released first, so no claim is left holding a moved row.
// A row whose message the replacement already holds (the admitted request's
// own message arrives through its recovery delivery) is a duplicate and
// fails. Either way the predecessor's admission clock is cleared: it never
// belonged to the replacement.
const SUPERSEDED_REQUEST_REASON = 'superseded';
const CLEARED_ADMISSION = `admission_opened_at = NULL, admission_process_generation = NULL, admission_provider_session_id = NULL,
  admission_owner_epoch = NULL, admission_owner_launch_token = NULL, admitted_at = NULL, retry_armed_at = NULL, takeover_decided_at = NULL, brief_launch_token = NULL`;

function endPredecessorWakes(db, { request, now }) {
  const siblings = db.prepare(
    "SELECT id FROM resume_requests WHERE endpoint_id = ? AND id != ? AND state IN ('pending', 'claimed')",
  ).all(request.endpoint_id, request.id);
  const releaseClaim = db.prepare(
    "UPDATE claims SET state = 'released', outcome = 'failed', released_at = ? WHERE resource_type = 'resume_request' AND resource_id = ? AND state = 'claimed'",
  );
  const fail = db.prepare(
    "UPDATE resume_requests SET state = 'failed', replacement_failure_reason = ?, updated_at = ? WHERE id = ? AND state IN ('pending', 'claimed')",
  );
  for (const sibling of siblings) {
    releaseClaim.run(now, sibling.id);
    fail.run(SUPERSEDED_REQUEST_REASON, now, sibling.id);
  }
  const takeoverEnded = db.prepare("UPDATE endpoints SET state = 'dead', updated_at = ? WHERE id = ? AND state = 'takeover_pending'").run(now, request.endpoint_id).changes;
  return { superseded_request_count: siblings.length, takeover_ended: takeoverEnded === 1 };
}

function releaseClaimedDeliveries(db, { endpointId, now }) {
  const claimed = db.prepare("SELECT id FROM deliveries WHERE endpoint_id = ? AND state = 'claimed' AND read_at IS NULL").all(endpointId);
  const releaseClaim = db.prepare(
    "UPDATE claims SET state = 'released', outcome = 'failed', released_at = ? WHERE resource_type = 'delivery' AND resource_id = ? AND state = 'claimed'",
  );
  const reopen = db.prepare("UPDATE deliveries SET state = 'pending', updated_at = ? WHERE id = ? AND state = 'claimed'");
  for (const row of claimed) {
    releaseClaim.run(now, row.id);
    reopen.run(now, row.id);
  }
  return claimed.length;
}

function supersedePredecessorWork(db, { request, replacementEndpointId, now }) {
  const ended = endPredecessorWakes(db, { request, now });
  const releasedClaimCount = releaseClaimedDeliveries(db, { endpointId: request.endpoint_id, now });
  const moved = db.prepare(
    `UPDATE deliveries SET endpoint_id = ?, ${CLEARED_ADMISSION}, updated_at = ?
      WHERE endpoint_id = ? AND state = 'pending' AND read_at IS NULL
        AND NOT EXISTS (SELECT 1 FROM deliveries adopted WHERE adopted.endpoint_id = ? AND adopted.message_id = deliveries.message_id)`,
  ).run(replacementEndpointId, now, request.endpoint_id, replacementEndpointId);
  const duplicates = db.prepare(
    `UPDATE deliveries SET state = 'failed', ${CLEARED_ADMISSION}, updated_at = ?
      WHERE endpoint_id = ? AND state = 'pending' AND read_at IS NULL`,
  ).run(now, request.endpoint_id);
  return {
    ...ended,
    moved_delivery_count: moved.changes,
    released_delivery_claim_count: releasedClaimCount,
    failed_duplicate_count: duplicates.changes,
  };
}

// A refusal is a terminal failure that is the daemon's own verdict, not a
// provider's: it records its reason (never the exact_session_unavailable that
// admits a replacement) and marks the request's root needs_attention.
const REFUSAL_CWD_NOT_FOUND = 'cwd_not_found';

function failRequest(db, { requestId, now = new Date(), admitReplacement: shouldAdmitReplacement = false, refusal = null, logger } = {}) {
  return withTransaction(db, () => {
    db.prepare(
      "UPDATE claims SET state = 'released', outcome = 'failed', released_at = ? WHERE resource_type = 'resume_request' AND resource_id = ? AND state = 'claimed'",
    ).run(now.toISOString(), requestId);
    db.prepare(
      `UPDATE resume_requests
          SET state = 'failed',
              replacement_failure_reason = CASE WHEN ? = 1 THEN ? ELSE replacement_failure_reason END,
              updated_at = ?
        WHERE id = ? AND state IN ('pending', 'claimed')`,
    ).run(shouldAdmitReplacement ? 1 : 0, EXACT_SESSION_UNAVAILABLE, now.toISOString(), requestId);
    const refused = () => db.prepare('SELECT conversation_id, message_id FROM resume_requests WHERE id = ?').get(requestId);
    // The daemon's own refusal is the root's evidence a replacement needs (as a custody loss is): marked first and kept (the replacement's recovery.context re-checks it); the refusal stands only when no replacement took the message.
    if (refusal && shouldAdmitReplacement) markRootAttention(db, refused(), { source: refusal.attentionSource, now: now.toISOString() });
    const replacement = shouldAdmitReplacement ? admitReplacement(db, { requestId, now: now.toISOString(), logger }) : null;
    if (refusal && !replacement) {
      db.prepare('UPDATE resume_requests SET replacement_failure_reason = ? WHERE id = ?').run(refusal.reason, requestId);
      markRootAttention(db, refused(), { source: refusal.attentionSource, now: now.toISOString() });
    }
    return replacement;
  });
}

// Plan §2.5 «Launch failure after commit». A request whose endpoint is still
// sessionless at its terminal failure never started a session: the launch
// itself failed. Tracked work (the message opened or offered work) marks its
// root needs_attention through the existing attention path; an informational
// message has no root, so its delivery to that placeholder fails instead.
// Nothing is retried and no root is invented. Called after custody
// reconciliation so the more specific source is the one that stands.
const LAUNCH_FAILED_ATTENTION = 'resume.launch_failed';

function trackedRootFor(db, messageId) {
  return db.prepare(trackedRootSql('?')).get(messageId)?.id ?? null;
}

// `sessionBound` is a failure of a resume the daemon ended on purpose for an
// existing session another app holds (F34): the session is fine and the
// message is unread, so the delivery is never failed (it is read at the
// session's next natural run) and an untracked message is surfaced by the
// projection alone. `cwdGone` (the target's folder no longer exists) is
// terminal for the message whatever it tracks and whether or not the endpoint
// ever had a session: tracked work still gets its attention, and the delivery
// fails either way (retrying can never succeed, and the dead endpoint would
// keep waking on it).
function surfaceLaunchFailure(context, { requestId, reason, attentionSource = LAUNCH_FAILED_ATTENTION, sessionBound = false, cwdGone = false }) {
  const { db } = context;
  const now = new Date().toISOString();
  const surfaced = withTransaction(db, () => {
    const request = db.prepare(
      `SELECT r.id, r.endpoint_id, r.message_id, r.state, e.provider_session_id
         FROM resume_requests r JOIN endpoints e ON e.id = r.endpoint_id WHERE r.id = ?`,
    ).get(requestId);
    if (request?.state !== 'failed' || (!sessionBound && !cwdGone && request.provider_session_id !== null)) return null;
    db.prepare('UPDATE resume_requests SET replacement_failure_reason = COALESCE(replacement_failure_reason, ?) WHERE id = ?').run(reason, requestId);
    const rootId = trackedRootFor(db, request.message_id);
    if (rootId) {
      db.prepare(
        `INSERT INTO root_attention (root_obligation_id, stop_block_count, attention_source, first_marked_at, last_block_at, updated_at)
         VALUES (?, 1, ?, ?, ?, ?)
         ON CONFLICT(root_obligation_id) DO UPDATE SET attention_source = excluded.attention_source, last_block_at = excluded.last_block_at, updated_at = excluded.updated_at`,
      ).run(rootId, attentionSource, now, now, now);
      if (!cwdGone) return { request, rootId, deliveryFailed: false };
    }
    if (sessionBound) return { request, rootId: null, deliveryFailed: false };
    const failed = db.prepare(
      `UPDATE deliveries SET state = 'failed', updated_at = ?
        WHERE message_id = ? AND endpoint_id = ? AND read_at IS NULL AND state != 'failed'`,
    ).run(now, request.message_id, request.endpoint_id);
    return { request, rootId, deliveryFailed: failed.changes > 0 };
  });
  if (!surfaced) return false;
  context.logger?.warn({
    event: 'resume.launch_failed',
    params: { resume_request_id: requestId, endpoint_id: surfaced.request.endpoint_id, message_id: surfaced.request.message_id },
    result: { tracked: surfaced.rootId !== null, root_obligation_id: surfaced.rootId, delivery_failed: surfaced.deliveryFailed, reason },
    status: 'surfaced',
  });
  return surfaced.deliveryFailed;
}

/**
 * Ends a resume of an existing session another app holds, visibly (F34). The
 * request fails with `reason` and goes through the launch-failure path:
 * tracked work marks its root needs_attention, an untracked message shows in
 * `agent threads`. The delivery is left unread for the session's next natural
 * run. Fenced like every other decision on a launch: with a claim `token`
 * only that live launch's own still-held claim may end the request; without
 * one only a request still waiting (pending) can be.
 */
function endHostedRequest(context, { request, token = null, reason, now }) {
  const { db } = context;
  const live = token === null
    ? db.prepare("SELECT 1 AS yes FROM resume_requests WHERE id = ? AND state = 'pending'").get(request.id)
    : db.prepare(
      `SELECT 1 AS yes FROM claims c JOIN resume_requests r ON r.id = c.resource_id
        WHERE c.resource_type = 'resume_request' AND c.resource_id = ? AND c.token = ?
          AND c.state = 'claimed' AND c.outcome IS NULL AND r.state = 'claimed'`,
    ).get(request.id, token);
  if (!live) return false;
  failRequest(db, { requestId: request.id, now });
  surfaceLaunchFailure(context, { requestId: request.id, reason, attentionSource: hostedAttentionSource(reason), sessionBound: true });
  stageTerminalFailureNotice(context, { requestId: request.id });
  tellSendersNotWoken(context, request, { reason, cause: `its session could not be reached (reason: ${reason})` });
  return true;
}

// A classified child diagnostic says why the launch failed; anything else
// only says that the child exited before its session started.
function launchExitReason(diagnostic) {
  return diagnostic === null || ['unclassified_child_error', 'no_stderr'].includes(diagnostic) ? 'child_exited' : diagnostic;
}

// A child may exit after its lease was reclaimed or its message was read.
// Only that launch's still-held claim may decide transport failure.
function failSupervisedAttempt(db, { requestId, token, unavailable = false, authenticationFailed = false, rateLimited = false, resetsAtMs = null, terminalReason = null, now = new Date(), logger }) {
  return withTransaction(db, () => {
    const row = db.prepare(
      `SELECT c.* FROM claims c JOIN resume_requests r ON r.id = c.resource_id
        WHERE c.resource_type = 'resume_request' AND c.resource_id = ? AND c.token = ?
          AND c.state = 'claimed' AND r.state = 'claimed'`,
    ).get(requestId, token);
    if (!row) return null;
    const limit = limitOutcome(db, { rateLimited, unavailable, requestId, claimId: row.id, nowMs: now.getTime(), resetsAtMs });
    if (limit?.delayMs) return holdClaimForLimit(db, { row, limit, resetsAtMs, now });
    const delayMs = authenticationFailed ? AUTH_RETRY_DELAYS_MS[row.attempt_count - 1] ?? null : null;
    if (delayMs !== null && !unavailable && row.attempt_count < MAX_RESUME_ATTEMPTS) {
      // A held claim fences siblings; outcome 'backoff' lets newer mail cut it short (runResumerTick).
      const retryAt = new Date(now.getTime() + delayMs).toISOString();
      db.prepare("UPDATE claims SET lease_expires_at = ?, outcome = 'backoff' WHERE id = ?").run(retryAt, row.id);
      return { state: 'backoff', attempt: row.attempt_count, delay_ms: delayMs, retry_at: retryAt };
    }
    const reason = terminalReason ?? limit?.reason ?? null;
    const state = unavailable || authenticationFailed || reason || row.attempt_count >= MAX_RESUME_ATTEMPTS ? 'failed' : 'pending';
    releaseClaim(db, { row, outcome: 'failed', now });
    db.prepare(
      `UPDATE resume_requests SET state = ?, updated_at = ?,
         replacement_failure_reason = CASE WHEN ? THEN ? ELSE COALESCE(?, replacement_failure_reason) END
        WHERE id = ? AND state = 'claimed'`,
    ).run(state, now.toISOString(), unavailable ? 1 : 0, EXACT_SESSION_UNAVAILABLE, reason, requestId);
    const replacement = unavailable ? admitReplacement(db, { requestId, now: now.toISOString(), logger }) : null;
    return { state, attempt: row.attempt_count, reason, ...(replacement ? { replacement } : {}) };
  });
}

// A launch names every unread message on its endpoint in its brief, so the
// pending requests for those messages ride its authentication sequence:
// they share its notices and end with it. A request whose message the
// brief did not name starts a sequence of its own.
function carriedSequence(db, { requestId, messageIds }) {
  const request = db.prepare('SELECT id, endpoint_id, conversation_id FROM resume_requests WHERE id = ?').get(requestId);
  const siblings = messageIds.length === 0 ? [] : db.prepare(
    `SELECT id, conversation_id, message_id FROM resume_requests
      WHERE endpoint_id = ? AND id != ? AND state = 'pending' AND reason != 'availability_takeover'
        AND recovery_mode IS NULL AND message_id IN (${messageIds.map(() => '?').join(',')})
      ORDER BY created_at ASC, id ASC`,
  ).all(request.endpoint_id, requestId, ...messageIds);
  return { request, siblings };
}

function endSequenceSiblings(db, { siblings, now = new Date() }) {
  withTransaction(db, () => {
    const fail = db.prepare("UPDATE resume_requests SET state = 'failed', updated_at = ? WHERE id = ? AND state = 'pending'");
    for (const sibling of siblings) fail.run(now.toISOString(), sibling.id);
  });
}

// One notice per conversation a sequence carried, keyed on the earliest
// carried request in it, so the first refusal tells the user at once and a
// later failure in the same sequence stages nothing new for that thread.
function stageSequenceNotices(context, { request, siblings }) {
  const noticed = new Map();
  for (const carried of [request, ...siblings]) {
    if (noticed.has(carried.conversation_id)) continue;
    noticed.set(carried.conversation_id, stageTerminalFailureNotice(context, { requestId: carried.id }));
  }
  return [...noticed.values()].filter(Boolean);
}

// A backoff hold waits for the provider, not for the user: mail that
// arrived after the held launch is the user's retry (answering the notice
// is the retry it offers), so the hold ends now and this tick relaunches
// with the new message in the brief. Read first, so an idle tick writes
// nothing.
function yieldBackoffHoldsToNewerMail(db, now) {
  const nowIso = now.toISOString();
  const holds = db.prepare(
    `SELECT c.id FROM claims c JOIN resume_requests held ON held.id = c.resource_id
      WHERE c.resource_type = 'resume_request' AND c.state = 'claimed' AND c.outcome = 'backoff' AND c.lease_expires_at > ?
        AND EXISTS (
          SELECT 1 FROM resume_requests newer
           WHERE newer.endpoint_id = held.endpoint_id AND newer.id != held.id
             AND newer.state = 'pending' AND newer.created_at > c.claimed_at
        )`,
  ).all(nowIso);
  if (holds.length === 0) return;
  withTransaction(db, () => {
    const release = db.prepare("UPDATE claims SET lease_expires_at = ? WHERE id = ? AND state = 'claimed' AND outcome = 'backoff'");
    for (const hold of holds) release.run(nowIso, hold.id);
  });
}

function settleSupervisedFailure(db, { endpointId, capture }) {
  return withTransaction(db, () => {
    const changed = db.prepare(
      `UPDATE endpoints SET state = 'dead', updated_at = ?
        WHERE id = ? AND state = 'busy' AND process_generation = ? AND owner_launch_token = ?`,
    ).run(new Date().toISOString(), endpointId, capture.predictedProcessGeneration, capture.launchToken);
    return { repaired: changed.changes === 1 };
  });
}

function stageTerminalFailureNotice(context, { requestId }) {
  try {
    const notice = withTransaction(context.db, () => stageTerminalResumeFailureNotice(context.db, { requestId }));
    if (notice?.liveDeliveries?.length) {
      pushLiveDeliveryEvents(context, { conversationId: notice.conversation_id, liveDeliveries: notice.liveDeliveries });
    }
    return notice;
  } catch (error) {
    context.logger?.warn({ event: 'resume_terminal_failure_notice_unavailable', resume_request_id: requestId, code: error.code, message: error.message });
    return null;
  }
}

// A wake refused because the target's folder is gone: the delivery fails (even
// under a tracked root) and, only when this call is what failed it, the
// sending agent, who is otherwise never told, gets one notice. Reached from the
// cwd check and from a spawn that fails after the folder vanished. Never
// relaunches. A session an app-server still hosts (F34) keeps its old
// handling: the delivery stays unread, and its sender is told so.
function endForGoneCwd(context, { request, hosted = false }) {
  const failed = surfaceLaunchFailure(context, { requestId: request.id, reason: REFUSAL_CWD_NOT_FOUND, attentionSource: 'resume.cwd_not_found', cwdGone: !hosted });
  stageTerminalFailureNotice(context, { requestId: request.id });
  if (hosted) return tellSendersNotWoken(context, request, { reason: REFUSAL_CWD_NOT_FOUND, cause: 'its folder no longer exists' });
  if (!failed) return logGoneCwdNotice(context, request, { status: 'skipped', reason: 'delivery_not_failed_here' });
  noticeSenderOfGoneCwd(context, request);
  tellSendersNotWoken(context, request, { reason: REFUSAL_CWD_NOT_FOUND, cause: 'its folder no longer exists' });
}

// The child process never existed (a missing binary): no retry fixes it.
function endUnstartable(context, request) {
  surfaceLaunchFailure(context, { requestId: request.id, reason: 'spawn_failed' });
  tellSendersNotWoken(context, request, { reason: 'spawn_failed', cause: 'it could not start (reason: spawn_failed)' });
}

// Child stdout carries the provider's own verdict: Claude writes "Not
// logged in" as a stream-json result, never to stderr (COE-2026-09-22
// defect 3). It goes to a private file that loses its name before the
// child starts: a pipe would hand the detached session EPIPE once the
// daemon restarts, and a named file would keep session text on disk. Only
// the tail is read, at exit, and only allowlisted fields leave it.
const CHILD_OUTPUT_TAIL_BYTES = 256 * 1024;
const PROVIDER_TOKEN = /^[a-z0-9_]{1,64}$/;

function openChildOutputCapture(context, requestId, runtime) {
  if (!context.stateRoot) return { fd: null, seen: null, runtime };
  let fd = null;
  try {
    const dir = path.join(context.stateRoot, 'resume-debug');
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    // A nonce, like the debug log: a stored id never becomes a path.
    const file = path.join(dir, `${randomBytes(16).toString('hex')}.stdout`);
    fd = fs.openSync(file, 'w+', 0o600);
    fs.unlinkSync(file);
  } catch (err) {
    if (fd !== null) closeQuietly(fd);
    context.logger?.warn({ event: 'resume_output_capture_unavailable', resume_request_id: requestId, message: err.message });
    return { fd: null, seen: null, runtime };
  }
  const capture = { fd, seen: null, runtime };
  (context.childOutputCaptures ??= new Set()).add(capture);
  return capture;
}

function closeQuietly(fd) {
  try {
    fs.closeSync(fd);
  } catch {
    // already closed; nothing else holds this descriptor
  }
}

function providerToken(value) {
  return typeof value === 'string' && PROVIDER_TOKEN.test(value) ? value : undefined;
}

function providerResultFromOutput(text, runtime) {
  const lines = text.split('\n');
  let result = {};
  let since = 0; // limit evidence counts only after the last successful turn or named non-limit error
  for (const [index, line] of lines.entries()) {
    const event = jsonLine(line);
    if (event?.type === 'result') {
      if (typeof event.is_error === 'boolean') result.is_error = event.is_error;
      if (providerToken(event.subtype)) result.subtype = event.subtype;
      if (providerToken(event.terminal_reason)) result.terminal_reason = event.terminal_reason;
    } else if (event?.type === 'assistant' && event.is_api_error_message === true && providerToken(event.error)) {
      result.error = event.error;
      if (event.error !== 'rate_limit') since = index + 1;
    } else if (event?.type === 'assistant' && !event.error) {
      result = { recovered: true }; // a successful turn: everything before it is stale
      since = index + 1;
    }
  }
  Object.assign(result, usageLimitFromLines(lines.slice(since), runtime));
  return Object.keys(result).length > 0 ? result : null;
}

function readProviderResultTail(fd, runtime) {
  const size = fs.fstatSync(fd).size;
  const start = Math.max(0, size - CHILD_OUTPUT_TAIL_BYTES);
  const buffer = Buffer.alloc(size - start);
  fs.readSync(fd, buffer, 0, buffer.length, start);
  // A trim leaves a hole of NUL bytes before the next write; it separates
  // lines like a newline does.
  const text = buffer.toString('utf8').replace(/\0+/g, '\n');
  if (start === 0) return providerResultFromOutput(text, runtime);
  // A tail that starts mid-line begins with a fragment no parser should see.
  const lineEnd = text.indexOf('\n');
  return lineEnd === -1 ? null : providerResultFromOutput(text.slice(lineEnd + 1), runtime);
}

function mergeProviderResult(earlier, later, wroteSince = true) { // output after a trim supersedes its limit verdict
  return earlier && !later?.recovered ? { ...(wroteSince ? withoutLimitEvidence(earlier) : earlier), ...later } : later;
}

/**
 * The capture holds everything a long child writes until it exits. Once it
 * passes CHILD_OUTPUT_TRIM_BYTES, the tick keeps what its tail says so far
 * and truncates it; the child keeps writing at its own offset, so the file
 * only grows a hole the filesystem does not store.
 */
function trimChildOutputCaptures(context) {
  for (const capture of context.childOutputCaptures ?? []) {
    if (capture.fd === null) continue;
    try {
      if (fs.fstatSync(capture.fd).size <= CHILD_OUTPUT_TRIM_BYTES) continue;
      capture.seen = mergeProviderResult(capture.seen, readProviderResultTail(capture.fd, capture.runtime));
      fs.ftruncateSync(capture.fd, 0);
    } catch (err) {
      context.logger?.warn({ event: 'resume_output_trim_failed', message: err.message });
    }
  }
}

/** Reads the capture's tail once and closes it; null when nothing is usable. */
function takeChildOutputResult(context, capture, requestId) {
  if (capture.fd === null) return null;
  const fd = capture.fd;
  capture.fd = null;
  context.childOutputCaptures?.delete(capture);
  try {
    return mergeProviderResult(capture.seen, readProviderResultTail(fd, capture.runtime), fs.fstatSync(fd).size > 0);
  } catch (err) {
    context.logger?.warn({ event: 'resume_output_read_failed', resume_request_id: requestId, message: err.message });
    return capture.seen;
  } finally {
    closeQuietly(fd);
  }
}

// Codex prints this on every launch with a stale ~/.codex/config.toml and runs on: it is not a config failure.
const CODEX_CONFIG_WARNING = /^.*(?:unrecognized configuration settings|` is ignored\.|more ignored settings\.).*$/gm;

// Child stderr is untrusted and may echo prompts, credentials, or config. Its only
// persisted forms: this allowlisted code, and stderrTail's bounded, redacted tail.
function childExitDiagnostic(stderr, unavailable, providerResult = null) {
  if (unavailable) return EXACT_SESSION_UNAVAILABLE;
  if (copilotLoadFailed(stderr)) return COPILOT_SESSION_UNAVAILABLE;
  if (providerResult?.error === 'authentication_failed') return 'authentication_failed';
  if (providerResult?.error === 'rate_limit') return 'rate_limited';
  if (/unexpected argument|--[\w-]+ only applies to|unknown option|unrecognized (?:argument|option)|invalid argument/i.test(stderr)) return 'invalid_arguments';
  if (/unauthorized|authentication|invalid api.key|not logged in|401\b/i.test(stderr)) return 'authentication_failed';
  if (/permission denied|access denied|EACCES/i.test(stderr)) return 'permission_denied';
  if (/rate.limit|429\b/i.test(stderr)) return 'rate_limited';
  if (/config|TOML|parsing.*JSON/i.test(stderr.replace(CODEX_CONFIG_WARNING, ''))) return 'configuration_error';
  if (/timed? ?out|ECONN|ENOTFOUND|network/i.test(stderr)) return 'connection_failed';
  return stderr.trim() ? 'unclassified_child_error' : 'no_stderr';
}

// The providers' own words for "that session is not on this machine",
// captured from the real CLIs resuming an id they never wrote:
//   Claude Code 2.1.284  `No conversation found with session ID: <id>`
//   Codex 0.158.0        `Error: thread/resume: thread/resume failed: no
//                         rollout found for thread id <id> (code -32600)`
// Retrying either cannot succeed, so they end the request at once as
// exact_session_unavailable instead of spending all MAX_RESUME_ATTEMPTS
// as unclassified_child_error. The generic spellings stay for older builds.
const EXACT_SESSION_UNAVAILABLE_PHRASES = [
  'session[_ -]?not[_ -]?found',
  'session[_ -]?does[_ -]?not[_ -]?exist',
  'unknown[_ -]?session',
  'no conversation found with session id',
  'no rollout found for thread id',
];

/** Provider exit status is never evidence: only an exact diagnostic tied to
 * the stored provider session can end the request terminally and admit a
 * cold replacement. */
export function exactSessionUnavailableDiagnostic({ runtime, form, sessionId, stderr }) {
  if (form !== 'resume' || typeof sessionId !== 'string' || sessionId.length === 0 || typeof stderr !== 'string') return false;
  const escaped = sessionId.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const exact = new RegExp(`(?:${EXACT_SESSION_UNAVAILABLE_PHRASES.join('|')})[^\\n]{0,160}${escaped}`, 'i');
  return ['claude-code', 'codex'].includes(runtime) && exact.test(stderr);
}

// The lifecycle cutover removed the legacy managed-attempt machinery this
// tick used to consult (findManagedAttempt/classifyManagedCustodyLoss):
// those queries and the custody-loss writes they drove referenced only
// legacy obligation columns that ceased at the cutover. Project Relay
// parent 4.1 restores SUPERVISED death semantics on the forward graph
// through the shared reconciler (plan «Technical Approach 5»), fenced by
// process and obligation generation so stale evidence stays inert:
//
//   - At claim time the tick captures the exact open custody the launch is
//     meant to serve plus the PREDICTED next endpoint process generation
//     (COALESCE(recorded, 0) + 1 — exactly what an adopting or reviving
//     runtime will stamp at its registration seam) and the row's CURRENT
//     owner epoch, which fences a zombie sibling whose registration lost
//     to another launch's despite the shared generation prediction.
//   - A spawn error or a supervised child EXIT delivers that capture to
//     reconcileCustodyLoss as positive death evidence: exact attempt/
//     delegation closed failed, root open, one route or attention record.
//     A late old-process exit whose captured generation lost an adoption
//     race fences inert; an exit AFTER the work terminated finds nothing
//     open and writes nothing — the terminal result won whole.
//   - Only the TERMINAL retry bound (MAX_RESUME_ATTEMPTS exhausted,
//     LC-R04's contract-valid expired lease) supplies lease-expiry death
//     evidence, observed at decision time; mid-retry expiry stays an
//     ordinary transport retry writing nothing.

/**
 * The launch-time custody capture: the open obligation rows the spawned
 * session would own, plus the process generation it will take at its
 * registration seam. Purely in-memory — a capture only ever fences
 * evidence produced by THIS launch, which lives exactly this long.
 *
 * The prediction mirrors the seam's actual rule (endpoint.register): a
 * generation is advanced only when a NEW process takes ownership — a NULL
 * recording (first adoption) or a DEAD row (resume-after-death revival).
 * A replay against a live busy/idle row is the same process re-asserting
 * itself and moves nothing, so predicting an advance there would fence
 * every later supervised exit of live-resumed custody stale forever.
 *
 * The OWNER-EPOCH values are read off the row rather than predicted: two
 * sibling launches predict identical generations, so only the row's own
 * ownership record can discriminate them (schema v11).
 *
 * `launchToken` is this launch's identity (schema v12) and is what finally
 * separates the siblings. The epoch alone cannot: both captures name the
 * pre-registration epoch, so fencing on it inert-fences the launch that
 * WENT ON to register too, stranding the custody it really owned. The
 * token the child carries is the token its registration stamps, so the
 * winner's own exit names exactly what the row holds while a loser's names
 * a token the winner replaced.
 *
 * The `recorded*` values are what the row held at capture time.
 * `recordedOwnerToken` is what keeps the fence positive-staleness-only: a
 * launch whose session never re-registered (a resume that replays against
 * a live row, a session that dies before its SessionStart hook) owns no
 * token, and its evidence must still be admitted while the column stands
 * exactly as it did at capture. `recordedProcessGeneration` serves the
 * SPAWN-ERROR shape the same way.
 */
function captureLaunchCustody(db, endpointId, launchToken) {
  const endpoint = db.prepare('SELECT process_generation AS g, state, owner_epoch AS epoch, owner_launch_token AS token, owner_process_pid AS pid, owner_process_start_identity AS start FROM endpoints WHERE id = ?').get(endpointId) ?? {};
  const recorded = endpoint.g ?? null;
  const seamAdvances = recorded === null || endpoint.state === 'dead' || endpoint.state === 'takeover_pending';
  return {
    launchToken,
    predictedProcessGeneration: seamAdvances ? (recorded ?? 0) + 1 : recorded,
    recordedProcessGeneration: recorded,
    observedOwnerEpoch: endpoint.epoch ?? 0,
    recordedOwnerToken: endpoint.token ?? null, recordedOwnerPid: endpoint.pid ?? null, recordedOwnerStart: endpoint.start ?? null,
    capturedNodes: db.prepare("SELECT id, generation FROM obligations WHERE custodian_endpoint_id = ? AND status = 'open'").all(endpointId),
  };
}

// A failed availability launch is transport failure, not death evidence: the rotated owner regime and
// durable request stay, so the next claim retries the same session and launch token. With `backoff`
// (an attempt that ended without receipt, item 48) the claim is held for its delay like the
// authentication backoff (a usage limit: the limit hold); the lapse returns it to pending with its
// attempt count, and its outcome keeps newer mail from cutting it short (yieldBackoffHoldsToNewerMail).
// Only a live launch's claim (no outcome yet) is decided, so a late second event changes nothing.
function releaseAvailabilityAttempt(db, { requestId, token, now = new Date(), backoff = false, rateLimited = false, unavailable = false, resetsAtMs = null }) {
  return withTransaction(db, () => {
    const row = db.prepare(
      `SELECT c.* FROM claims c JOIN resume_requests r ON r.id = c.resource_id
        WHERE c.resource_type = 'resume_request' AND c.resource_id = ? AND c.token = ?
          AND c.state = 'claimed' AND c.outcome IS NULL AND r.state = 'claimed' AND r.reason = 'availability_takeover'`,
    ).get(requestId, token);
    if (!row) return null;
    const held = holdIfLimited(db, { row, rateLimited, unavailable, requestId, resetsAtMs, now });
    if (held) return held;
    const delayMs = backoff && row.attempt_count < MAX_RESUME_ATTEMPTS ? takeoverRetryDelayMs(row.attempt_count) : 0;
    if (delayMs > 0) {
      const retryAt = new Date(now.getTime() + delayMs).toISOString();
      db.prepare("UPDATE claims SET lease_expires_at = ?, outcome = 'takeover_backoff' WHERE id = ?").run(retryAt, row.id);
      return { state: 'backoff', attempt: row.attempt_count, delay_ms: delayMs, retry_at: retryAt };
    }
    releaseClaim(db, { row, outcome: 'failed', now });
    db.prepare("UPDATE resume_requests SET state = 'pending', updated_at = ? WHERE id = ? AND state = 'claimed' AND reason = 'availability_takeover'")
      .run(now.toISOString(), requestId);
    return { state: 'pending', attempt: row.attempt_count };
  });
}

// An exhausted takeover hands the session back instead of fencing it forever
// (Oct 9 2026): the endpoint leaves takeover_pending and the
// delivery is receivable again. Only the exact regime the reconciler decided
// (same generation and session, epoch one past the delivery's admission) is
// released; anything else moved on and is left alone.
function releaseExhaustedTakeover(context, { request, now }) {
  const { db } = context;
  const nowIso = now.toISOString();
  const released = withTransaction(db, () =>
    restoreTakeoverPredecessor(db, { endpointId: request.endpoint_id, messageId: request.message_id, now: nowIso }));
  context.logger?.[released ? 'info' : 'warn']?.({
    event: 'availability_takeover_released',
    params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, message_id: request.message_id },
    result: { decision: released ? 'predecessor_restored' : 'owner_changed', delivery_id: released },
    status: released ? 'ok' : 'skipped',
  });
  return released !== null;
}

// Every takeover attempt that ends without receipt goes through here, so
// each one logs its decision once, at the moment it is made.
function endAvailabilityAttempt(context, { request, token, now, cause, limit = {} }) {
  const released = releaseAvailabilityAttempt(context.db, { requestId: request.id, token, now, backoff: true, ...limit });
  if (released?.state === 'backoff') {
    logTakeoverRelaunchDecision(context, { request, decision: 'backoff', attempt: released.attempt, cause: released.cause ?? cause, delay_ms: released.delay_ms, retry_at: released.retry_at });
  } else if (released?.state === 'pending') {
    logTakeoverRelaunchDecision(context, { request, decision: 'released', attempt: released.attempt, cause });
  } else if (released?.state === 'failed') { // a usage limit still in force 24 h on: end it as the ordinary path does
    logTakeoverRelaunchDecision(context, { request, decision: 'failed', attempt: released.attempt, cause: released.cause });
    stageTerminalFailureNotice(context, { requestId: request.id });
    releaseExhaustedTakeover(context, { request, now });
    noticeSenderOfGoneCwd(context, request, USAGE_LIMIT_NOTICE);
  }
  return released;
}

/**
 * What a supervised EXIT of THIS launch's own child asserts: the seam its
 * session would have stamped, the epoch it launched under, its own
 * ownership token, and the token the row carried when it looked. Built as
 * one object so no fence field can be dropped between the capture and the
 * reconciler — the exact gap that left the supervised path fenced by
 * generation alone.
 */
function exitEvidence(capture) {
  return {
    observedProcessGeneration: capture.predictedProcessGeneration,
    observedOwnerEpoch: capture.observedOwnerEpoch,
    observedOwnerToken: capture.launchToken,
    capturedOwnerToken: capture.recordedOwnerToken,
    capturedNodes: capture.capturedNodes,
  };
}

/**
 * What a launch that never STARTED asserts: the same ownership facts, and
 * the generation the row already held. An errored launch could not have
 * triggered its own stamping seam, so asserting the PREDICTED generation
 * would contradict any non-NULL recording and self-fence — while
 * failRequest had already failed the request terminally, stranding the
 * captured custody open forever.
 */
function spawnErrorEvidence(capture) {
  return {
    ...exitEvidence(capture),
    observedProcessGeneration: capture.recordedProcessGeneration,
  };
}

/**
 * The decision-time custody observation for terminal lease exhaustion: the
 * generation and epoch recorded NOW (a NULL generation recording fences
 * nothing — no runtime ever adopted; the epoch still names its regime) and
 * whatever open owned custody remains. The reconciler's obligation CAS,
 * not this read, is what keeps replaced attempt rows safe.
 */
function observeCurrentCustody(db, endpointId) {
  const row = db.prepare('SELECT process_generation AS g, owner_epoch AS epoch, owner_launch_token AS token FROM endpoints WHERE id = ?').get(endpointId);
  return {
    observedProcessGeneration: row?.g ?? null,
    observedOwnerEpoch: row?.epoch ?? 0,
    // Read at DECISION time, so both ownership facts are the live ones:
    // this observation is not a launch speaking, and it fences nothing.
    observedOwnerToken: row?.token ?? null,
    capturedOwnerToken: row?.token ?? null,
    capturedNodes: db.prepare("SELECT id, generation FROM obligations WHERE custodian_endpoint_id = ? AND status = 'open'").all(endpointId),
  };
}

/**
 * Delivers one supervised evidence observation to the shared reconciler.
 * Best-effort by construction: reconcileCustodyLoss already reports fenced
 * and failed decisions as counted no-ops, so a reconciliation problem can
 * never crash the tick or corrupt a transport lifecycle.
 */
function reconcileSupervisedEvidence(context, evidence) {
  // Forwarded WHOLE, never field by field: an enumeration here silently
  // dropped the owner-epoch fence once already, which left the supervised
  // path fenced by generation alone and let a zombie sibling's exit
  // destroy live adopted custody. The evidence builders above own the
  // shape; this function owns only the logging.
  const outcome = reconcileCustodyLoss(context, evidence);
  if (!outcome.decided && outcome.reason !== 'no_owned_open_work') {
    context.logger?.debug({
      event: 'TEMP DEATH supervised_evidence_inert',
      params: { endpoint_id: evidence.endpointId, evidence_kind: evidence.evidenceKind, reason: outcome.reason },
      status: 'ok',
    });
  }
  return outcome;
}

// A woken run is an agent session, not the daemon: on macOS the daemon runs as a
// launchd job at nice 0 so it is served first, and its children would inherit that. Woken runs keep
// the nice agent sessions run at (5), so the daemon stays ahead of the runs it serves. Only a
// process we really spawned is reniced; a unit test's fake child never is.
export const WOKEN_RUN_NICE = 5;
export function lowerWokenRunPriority(child, { logger, requestId, setPriority = os.setPriority, getPriority = os.getPriority } = {}) {
  if (child?.constructor?.name !== 'ChildProcess' || !Number.isInteger(child.pid)) return;
  try {
    const nice = Math.max(getPriority(), WOKEN_RUN_NICE);
    if (getPriority(child.pid) < nice) setPriority(child.pid, nice);
  } catch (err) {
    if (err?.code !== 'ESRCH') logger?.warn({ event: 'resume_priority_failed', resume_request_id: requestId, message: err.message });
  }
}

/**
 * One pass over the pending resume queue. Synchronous except for the
 * child's own lifetime: node:sqlite is synchronous and Node is
 * single-threaded, so a pass cannot interleave with an operation handler.
 *
 * `spawnFn` is a parameter so unit tests can drive every branch without
 * starting a process; the daemon always passes node:child_process spawn.
 * `clock` is when a child's later exit or error is decided (a takeover
 * backoff starts then); tests on a simulated clock pass their own.
 */
export function runResumerTick(context, { spawnFn = spawn, leaseMs = DEFAULT_LEASE_MS, spawnLeaseMs = SPAWN_LEASE_MS, now = new Date(), clock = () => new Date(), observeProcess = processObserverFor(context), observeThreadHost = threadHostObserverFor(context), budgetMs, liveRuntimes = null, planResume } = {}) {
  const startedAtMs = clock().getTime();
  const db = context.db;
  const logger = context.logger;
  // Watch expiry reconciliation runs FIRST inside the same pass (plan
  // «Technical Approach 3»: expiry reconciliation beside the resumer, same
  // bounded/durable/CAS discipline): an expiry decided at the top of this
  // pass writes its parent wake route in time for the candidate SELECT
  // below, so one tick can both decide a dead offer and wake its parent.
  const watchSummary = runWatchReconciliation(context, { now });
  runScheduledWakes(context, { now });
  sweepStaleChannelCopies(context, { now });
  const summary = { candidates: 0, spawned: 0, failed: 0, skipped: 0, watches_expired: watchSummary.expired, custody_losses: 0 };

  // One snapshot per tick (plan W1 «Registration lifecycle», last
  // sentence): the candidate-name list below and every invocation this
  // pass builds read the SAME frozen registry view, so a runtime.register
  // landing mid-tick swaps context.runtimeRegistry for the NEXT tick and
  // can never make this one mix generations. Unit fixtures without a
  // registry on their context fall back to a builtin-only instance over
  // the same state root; the daemon always wires the real snapshot.
  const registry = context.runtimeRegistry ?? createRuntimeRegistry({ stateRoot: context.stateRoot });
  const runtimes = selectableRuntimes(registry);

  // A delivery that predates the old owner's retirement or exit could not
  // use the normal resume route. Materialize precisely one wake only here,
  // after rechecking the terminated-retirement or owner-exit proof.
  materializeSuccessorRequests(db, now.toISOString(), { staleAfterMs: context.resumeStaleAfterMs ?? DEFAULT_RESUME_STALE_AFTER_MS, logger });
  // Open work whose holder stopped, with nothing coming. After
  // materialization, so every launch this pass will queue counts as coming (r17 F2).
  settleStalledHolders(context, now);

  trimChildOutputCaptures(context);
  yieldBackoffHoldsToNewerMail(db, now);

  // F34: a prompt queued to an app-server keeps its claim only while it may
  // still run; settle the finished and abandoned ones before holding any.
  settleHostedQueues(context, { now, observeThreadHost });

  // A claim whose own child is still running is not unconfirmed: extend it
  // before the reap below can see it as lapsed (F28).
  holdClaimsOfLiveChildren(context, now);

  // Return anything whose lease lapsed without confirmation to `pending`
  // first, so this pass sees it (claims_shared.reapExpired carries
  // attempt_count forward on the claim row). Checked before the
  // transaction is opened: an idle daemon must not take a write lock once
  // a second for nothing. A claim that expires between the check and the
  // next tick is reaped by that next tick.
  const expired = db
    .prepare("SELECT 1 FROM claims WHERE resource_type = 'resume_request' AND state = 'claimed' AND lease_expires_at <= ? LIMIT 1")
    .get(now.toISOString());
  if (expired) {
    withTransaction(db, () => reapExpired(db, 'resume_request', now));
  }
  // A replacement is admitted only from durable, closed adapter evidence.
  // Spawn errors, process exits and expired claims never write that taxonomy.
  const attributableFailures = db.prepare(
    `SELECT r.id, r.endpoint_id FROM resume_requests r JOIN endpoints e ON e.id = r.endpoint_id
      WHERE r.state = 'failed' AND (r.recovery_mode IS NULL OR r.recovery_mode != 'replacement')
        AND r.replacement_endpoint_id IS NULL
        AND r.replacement_failure_reason = ?
        AND ${NOT_SUPERSEDED_ENDPOINT}`,
  ).all(EXACT_SESSION_UNAVAILABLE);
  for (const failure of attributableFailures) {
    // Admission releases the predecessor's claims and moves its unread
    // deliveries; a supervised child of ours may still adopt it, so wait
    // for its exit (the exit path re-reads the same durable facts).
    const liveChild = liveResumeChildFor(context, failure.endpoint_id);
    if (liveChild) {
      logger?.debug?.({ event: 'resume_replacement_admission_deferred', params: { resume_request_id: failure.id, endpoint_id: failure.endpoint_id }, result: { live_child_request_id: liveChild.requestId }, status: 'deferred' });
      continue;
    }
    // The typed adapter fact is attributable to the stored endpoint, so it
    // closes only that exact recorded custody before a fresh identity exists.
    reconcileSupervisedEvidence(context, {
      endpointId: failure.endpoint_id,
      evidenceKind: EXACT_SESSION_UNAVAILABLE,
      ...observeCurrentCustody(db, failure.endpoint_id),
      notifyRequester: false,
    });
    const replacement = withTransaction(db, () => admitReplacement(db, { requestId: failure.id, now: now.toISOString(), logger }));
    if (replacement) {
      logger?.info?.({
        event: 'resume_replacement_admitted',
        params: { resume_request_id: failure.id, endpoint_id: failure.endpoint_id },
        result: replacement,
        status: 'ok',
      });
    }
  }

  // The IN list carries every STORED spelling each daemon-strategy record
  // must match — canonical ids and their legacy aliases ('claude' rows
  // stay eligible for managed resume without being rewritten) plus the
  // exact manifest ids. External-strategy records are never selected.
  const selectableRuntimeIds = runtimes.ids;
  const runtimePlaceholders = selectableRuntimeIds.map(() => '?').join(',');
  const coalescedEndpointPredicate = resumableEndpointPredicate('pending');
  const endpointParams = resumableEndpointParams();
  const nowIso = now.toISOString();
  const selectable = selectablePendingSql('r', runtimes, nowIso); // shared with the stalled-holder catch-all
  const coalesced = db
    .prepare(
      `SELECT pending.id AS queued_request_id, pending.endpoint_id AS endpoint_id,
              active.id AS active_request_id, active_claim.lease_expires_at AS lease_expires_at
         FROM resume_requests pending
         JOIN endpoints e ON e.id = pending.endpoint_id
         JOIN resume_requests active ON active.endpoint_id = pending.endpoint_id AND active.state = 'claimed'
         JOIN claims active_claim
           ON active_claim.resource_type = 'resume_request'
          AND active_claim.resource_id = active.id
          AND active_claim.state = 'claimed'
        WHERE pending.state = 'pending'
          AND (${coalescedEndpointPredicate})
          AND ${endpointHasWakingUnreadSql('e.id')}
          AND e.runtime IN (${runtimePlaceholders})
          AND active_claim.lease_expires_at > ?
          AND NOT EXISTS (
            SELECT 1
              FROM resume_requests earlier
             WHERE earlier.endpoint_id = pending.endpoint_id
               AND earlier.state = 'pending'
               AND (earlier.created_at < pending.created_at OR (earlier.created_at = pending.created_at AND earlier.id < pending.id))
          )
        ORDER BY pending.created_at ASC, pending.id ASC
        LIMIT ?`,
    )
    .all(...endpointParams, ...selectableRuntimeIds, nowIso, CANDIDATE_QUERY_LIMIT);
  for (const row of coalesced) {
    logEndpointLaunchCoalesced(logger, {
      endpointId: row.endpoint_id,
      queuedRequestId: row.queued_request_id,
      activeRequestId: row.active_request_id,
      leaseExpiresAt: row.lease_expires_at,
    });
  }
  const candidates = db
    .prepare(
      // created_at >= '' is true of every row (TEXT NOT NULL): it opts this whole-queue read into resume_requests_pending
      // (performance_indexes.mjs). holder_stall shares selectable.sql per endpoint and must not opt in.
      // A sessionless request whose placeholder a child already adopted
      // resumes that adopted session: a placeholder is cold-started at most
      // once, never beside the session it became (capture adaptation A2).
      `SELECT r.id AS id, COALESCE(r.session_id, e.provider_session_id) AS session_id, r.message_id AS message_id, r.endpoint_id AS endpoint_id, r.reason AS reason,
              r.principal_id AS principal_id, r.authority_reference AS authority_reference, e.runtime AS runtime, e.academy_agent_name AS academy_agent_name,
              e.academy_permission_mode AS academy_permission_mode, e.helm_run_id AS helm_run_id, e.helm_job_id AS helm_job_id, e.provider_session_id AS endpoint_session_id, r.created_at AS created_at
         FROM resume_requests r
         JOIN endpoints e ON e.id = r.endpoint_id
        WHERE ${selectable.sql}
          AND r.created_at >= ''
        ORDER BY r.created_at ASC, r.id ASC
        LIMIT ?`,
    )
    .all(...selectable.params, CANDIDATE_QUERY_LIMIT);
  summary.candidates = candidates.length;

  const fence = fenceSnapshotFor(context); // One read of homes.json and agents.json per tick
  for (const request of budgetedCandidates(context, candidates, { clock, startedAtMs, budgetMs })) {
    // Duplicate-start guard (plan §2.5, item 48): one in-flight launch per
    // endpoint, for every reason. A lapsed lease is not proof the child
    // exited, so a live child this daemon launched defers both the retry
    // and the exhaustion verdict without spending an attempt; its exit or
    // adoption lets a later tick re-read the durable request/endpoint state.
    const inFlight = liveResumeChildFor(context, request.endpoint_id);
    if (inFlight) {
      summary.skipped += 1;
      deferForLiveChild(context, request, inFlight, now);
      continue;
    }
    forgetDeferral(context, request.id);
    const fencedId = fencedAgentOf(context, fence, request); // Home is on another host, so no wake or spawn on any path
    if (fencedId) {
      summary.failed += refuseFencedHome({ context, request, agentId: fencedId, now, ops: { failRequest, surfaceLaunchFailure, stageTerminalFailureNotice, tellSendersNotWoken, releaseExhaustedTakeover } });
      continue;
    }

    // The retry bound, read off the claim primitive rather than a column
    // of our own: once this many attempts have been made and none
    // confirmed, the request is terminal and nothing further is launched.
    const lastClaim = db
      .prepare("SELECT attempt_count FROM claims WHERE resource_type = 'resume_request' AND resource_id = ? ORDER BY id DESC LIMIT 1")
      .get(request.id);
    if (lastClaim && lastClaim.attempt_count >= MAX_RESUME_ATTEMPTS) {
      failRequest(db, { requestId: request.id, now });
      stageTerminalFailureNotice(context, { requestId: request.id });
      summary.failed += 1;
      if (request.reason === 'availability_takeover') {
        releaseExhaustedTakeover(context, { request, now });
        logger?.warn({
          event: 'availability_takeover_attempts_exhausted',
          resume_request_id: request.id,
          endpoint_id: request.endpoint_id,
          runtime: request.runtime,
          attempts: lastClaim.attempt_count,
        });
        continue;
      }
      // Terminal lease exhaustion is LC-R04's contract-valid expired-lease
      // death evidence: every launch window lapsed unconfirmed. The
      // observation names the generation recorded NOW and the custody
      // still open NOW; the reconciler's obligation CAS fences any custody
      // that moved to a replacement attempt row meanwhile.
      const exhausted = reconcileSupervisedEvidence(context, {
        endpointId: request.endpoint_id,
        evidenceKind: 'lease_expired',
        ...observeCurrentCustody(db, request.endpoint_id),
      });
      if (exhausted.decided) summary.custody_losses += 1;
      surfaceLaunchFailure(context, { requestId: request.id, reason: 'attempts_exhausted' });
      tellSendersNotWoken(context, request, { reason: 'attempts_exhausted', cause: `it did not start in ${lastClaim.attempt_count} attempts` });
      logger?.warn({
        event: 'resume_attempts_exhausted',
        resume_request_id: request.id,
        endpoint_id: request.endpoint_id,
        runtime: request.runtime,
        attempts: lastClaim.attempt_count,
      });
      continue;
    }

    // never-wait 2.3.2: one agent process per session. A run whose host is
    // live (in.pid) gets this mail by push; the request waits a tick. The
    // skip is logged once per live run, not per tick (review M2). It runs
    // before the brief is built, so a skipped tick costs no queries (review L1).
    const liveRunSkips = (context.liveRunSkips ??= new Set());
    if (!(context.stateRoot && isSafeSessionId(request.session_id) && liveRunHost(context.stateRoot, request.session_id))) {
      liveRunSkips.delete(request.endpoint_id);
    } else {
      summary.skipped += 1;
      if (liveRunSkips.has(request.endpoint_id)) continue;
      liveRunSkips.add(request.endpoint_id);
      logger?.info({
        event: 'resume.live_run',
        params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime },
        result: { decision: 'skip_this_tick', reason: 'run_host_live' },
        status: 'skipped',
      });
      continue;
    }

    // Everything that can end or defer this request without a brief runs first, in its old order; then a live owner defers
    // it before the brief is paid for.
    const unread = unreadDeliveriesForEndpoint(db, request.endpoint_id);
    const messageIds = unread.map((row) => row.message_id);
    const externalMessageIds = new Set(db.prepare(`SELECT m.id FROM deliveries d JOIN messages m ON m.id = d.message_id
      WHERE d.endpoint_id = ? AND d.state != 'failed' AND d.read_at IS NULL AND m.origin = 'inbound' AND m.origin_channel_route_id IS NOT NULL`).all(request.endpoint_id).map((row) => row.id));
    // Same captured snapshot as the candidate list; registry.get canonicalizes a stored legacy spelling ('claude').
    const runtimeRecord = registry.get(request.runtime);
    // The home decides first, Copilot included: a wake whose home is not confirmed on this runtime plans no Copilot wake or refusal.
    const homeDecides = Boolean(liveRuntimes && request.academy_agent_name && !homeKeepsRuntime({ request, liveRuntimes, registry }));
    const wakePlan = homeDecides ? null : planCopilotWake({ record: runtimeRecord, request, messageIds, externalMessageIds, pendingContext: new Map(), briefFor: resumeBrief });
    if (wakePlan?.refusal) {
      summary.failed += refuseCopilotWake({ context, request, refusal: wakePlan.refusal, now, ops: { failRequest, stageTerminalFailureNotice, tellSendersNotWoken } });
      continue;
    }
    if (!wakePlan && !homeDecides && runtimeRecord?.resumeStrategy !== 'daemon') {
      summary.skipped += 1; // unreachable: the query keeps daemon-strategy ids; guards a future change from an untyped spawn
      continue;
    }
    // One context per unread message, built the first time a brief needs it.
    let pendingContext = null;
    const contextOf = () => (pendingContext ??= new Map(unread.map((row) => [row.message_id, notificationContext(db, row.message_id, { deliveryId: row.id })])));

    // F34: a session a live app-server hosts cannot be resumed by a second
    // writer. Deliver through the app-server; a takeover (which needs a
    // fresh process under a rotated owner token) and a runtime with no queue
    // wait instead, spending nothing, until the host lets go.
    let hostedVehicle = false;
    let queued = null;
    if (!wakePlan && request.session_id && Array.isArray(runtimeRecord?.hostedQueueArgsTemplate)) {
      let host = observeHostedSession(context, { request, observeThreadHost, nowMs: now.getTime() });
      if (host.hosted === null) {
        // Nobody can say whether an app-server holds the thread, so no writer
        // is started and no queue is tried: the request waits unclaimed, no
        // attempt spent, and is re-probed with a growing pause. A probe that
        // never answers for the whole window ends the request visibly, but
        // only on a fresh answer: the cached one can be a minute old, and a
        // host that became readable since is delivered to as usual.
        const nowMs = now.getTime();
        const unknownFor = nowMs - unknownSinceFor(context, { id: request.id, pending: isHostProbePending(host) }, nowMs);
        const cachedReason = host.reason;
        if (unknownFor < HOST_UNKNOWN_WINDOW_MS || isHostProbePending((host = observeHostedSession(context, { request, observeThreadHost, nowMs, fresh: true })))) {
          summary.skipped += 1;
          logHostedDeferral(context, request, host, 'host_unknown_waits');
          continue;
        }
        if (host.hosted === null) {
          const ended = endHostedRequest(context, { request, reason: CODEX_HOST_UNKNOWN, now });
          summary.failed += ended ? 1 : 0;
          unknownHostSince.get(context)?.delete(request.id);
          logger?.warn({
            event: 'resume.hosted_session',
            params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason },
            result: { decision: 'host_unknown_window_expired', hosted: null, reason: host.reason, window_ms: HOST_UNKNOWN_WINDOW_MS, unknown_for_ms: unknownFor, fresh_probe: true, ended },
            status: 'surfaced',
          });
          continue;
        }
        logger?.info({
          event: 'resume.hosted_session',
          params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason },
          result: { decision: 'host_unknown_deadline_reprobe', hosted: host.hosted, reason: host.reason, cached_reason: cachedReason, window_ms: HOST_UNKNOWN_WINDOW_MS, unknown_for_ms: unknownFor },
          status: 'ok',
        });
      }
      unknownHostSince.get(context)?.delete(request.id);
      if (host.hosted === true) {
        queued = request.reason === 'availability_takeover' || request.academy_agent_name
          ? null
          : buildHostedQueueInvocation({ record: runtimeRecord, sessionId: request.session_id, messageIds, externalMessageIds, pendingContext: contextOf() });
        if (queued === null) {
          summary.skipped += 1;
          logHostedDeferral(context, request, host, request.reason === 'availability_takeover' ? 'takeover_waits_for_host' : 'no_queue_vehicle_waits_for_host');
          continue;
        }
        hostedVehicle = true;
        logHostedDeferral(context, request, host, 'deliver_through_app_server');
      } else {
        contextMap(loggedHostedDeferrals, context).delete(request.id);
        // A "not hosted" read is not progress: the counters stay until a queue
        // is accepted or the request ends. Clearing them here let a not-hosted
        // probe followed by a writer conflict restart both bounds forever
        // (re-check 5). The counters belong to this request, so a later
        // request starts fresh anyway.
      }
    }

    const blocked = claimBlock(db, request, nowIso);
    if (blocked.skipped) {
      summary.skipped += 1;
      logClaimSkip({ context, request, claim: blocked, now });
      continue;
    }
    const earlyFence = request.session_id ? checkLaunchFence(db, request.endpoint_id, observeProcess, liveOwnersFor(context), now.getTime()) : null;
    if (earlyFence?.outcome === 'deferred') {
      summary.skipped += 1;
      logClaimSkip({ context, request, claim: { launchFence: earlyFence }, now });
      continue;
    }

    // The home's runtime at wake time decides, never the stored one. It runs only for a wake that can launch (no
    // live owner, host or claim), and the switch re-asks that inside its own transaction. A null map (direct callers) skips it.
    if (liveRuntimes && request.academy_agent_name) {
      const launchable = () => !claimBlock(db, request, nowIso).skipped && (!request.session_id || checkLaunchFence(db, request.endpoint_id, observeProcess, liveOwnersFor(context), now.getTime()).outcome !== 'deferred');
      const home = checkHomeRuntime(context, { request, liveRuntimes, registry, now, launchable });
      if (home === 'terminal') {
        failRequest(db, { requestId: request.id, now, refusal: { reason: UNRESOLVABLE_HOME, attentionSource: 'resume.runtime_unresolvable' } });
        stageTerminalFailureNotice(context, { requestId: request.id });
        surfaceLaunchFailure(context, { requestId: request.id, reason: UNRESOLVABLE_HOME }); tellSendersNotWoken(context, request, { reason: UNRESOLVABLE_HOME, cause: 'the runtime of its home could not be read (reason: runtime_unresolvable)' });
        summary.failed += 1;
        continue;
      }
      if (home !== 'same') {
        summary.skipped += 1;
        continue;
      }
    }
    const decided = scheduledResumeDecide(context, { planResume, liveRuntimes, request, hostedVehicle, cwd: existingChildCwd(request.authority_reference), now, summary, ops: { childEnv, failRequest, surfaceLaunchFailure, stageTerminalFailureNotice, tellSendersNotWoken, releaseExhaustedTakeover } }); if (!decided) continue;
    // The brief: only a request that can launch pays for it. No body without the app's read_inbox grant (review v2).
    const briefContext = contextOf();
    const bodies = endpointReadsInbox(db, request.endpoint_id) ? briefBodies(unread, { pendingContext: briefContext, takeover: request.reason === 'availability_takeover' }) : new Map();
    const wake = wakePlan && planCopilotWake({ record: runtimeRecord, request, messageIds, externalMessageIds, pendingContext: briefContext, bodies, briefFor: resumeBrief });
    const switchWake = runtimeSwitchWake(db, request);
    let invocation = queued ?? wake?.invocation ?? buildChildInvocation({
      briefLead: switchWake?.briefLead,
      record: runtimeRecord,
      sessionId: request.session_id,
      messageId: messageIds[0] ?? request.message_id,
      messageIds,
      academyAgentName: request.academy_agent_name,
      externalMessageIds,
      pendingContext: briefContext,
      bodies,
      // A fresh nonce, never a stored id: no database column may reach an argument vector (test/unit/no_child_process.test.mjs).
      debugFile: context.stateRoot ? path.join(context.stateRoot, 'resume-debug', `${randomBytes(16).toString('hex')}.log`) : null,
    });

    // The lease IS the confirmation window, so it is sized per form: a
    // cold start has more to do before its first `message.read` than a
    // resume does.
    const confirmationWindowMs = invocation.form === 'spawn' ? spawnLeaseMs : leaseMs;

    let claim;
    let resumePath = 'unknown';
    let endpointLaunchMode = null;
    let launchFence = null;
    try {
      claim = withTransaction(db, () => {
        // The endpoint state, re-read inside the transaction that takes
        // the claim. The reads before it are separate statements, and a
        // session can start a turn between them: whatever they saw, only a
        // state that is STILL resumable at claim time may be spawned for.
        // A skip leaves the request pending.
        const gate = claimBlock(db, request, nowIso);
        if (gate.skipped) return gate;
        resumePath = resumePathFor(gate.current);
        endpointLaunchMode = gate.current?.launch_mode ?? null;
        if (request.session_id) {
          launchFence = earlyFence && sameOwnerFence(earlyFence.owner, readOwnerFence(db, request.endpoint_id)) ? earlyFence : checkLaunchFence(db, request.endpoint_id, observeProcess, liveOwnersFor(context), now.getTime());
          if (launchFence.outcome === 'deferred') return { skipped: true, launchFence };
        }
        const acquired = acquireClaim(db, { resourceType: 'resume_request', resourceId: request.id, leaseMs: confirmationWindowMs, now });
        db.prepare("UPDATE resume_requests SET state = 'claimed', updated_at = ? WHERE id = ?").run(now.toISOString(), request.id);
        return acquired;
      });
    } catch (err) {
      // claim_held: an external resumer holds an unexpired lease on this
      // request. Exactly one resumer per request, so this pass leaves it.
      summary.skipped += 1;
      logger?.debug({ event: 'resume_claim_skipped', resume_request_id: request.id, code: err.code, message: err.message });
      continue;
    }

    if (claim.skipped) {
      // The endpoint woke up (or was closed) between selection and claim, or a live session needs an exact listener
      // before receipt.
      summary.skipped += 1;
      logClaimSkip({ context, request, claim, now });
      continue;
    }

    if (launchFence) logLaunchFence(context, request, launchFence);
    const cwd = existingChildCwd(request.authority_reference);
    if (cwd === null) {
      failRequest(db, { requestId: request.id, now, refusal: { reason: REFUSAL_CWD_NOT_FOUND, attentionSource: 'resume.cwd_not_found' } });
      endForGoneCwd(context, { request, hosted: hostedVehicle });
      summary.failed += 1;
      logger?.warn({
        event: 'resume.cwd_refused',
        params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason },
        result: { reason: REFUSAL_CWD_NOT_FOUND, outcome: 'failed', authority_reference: request.authority_reference },
        status: 'refused',
      });
      continue;
    }
    // Captured BEFORE the launch attempt: this is the exact custody the
    // spawned session would own and the generation it would stamp, frozen
    // at launch time so late evidence fences against whatever owns the
    // endpoint when the evidence finally arrives.
    // Takeover ownership was rotated atomically with the availability
    // decision.  Every retry presents that same token at SessionStart;
    // minting here would strand the decided successor identity.
    const launchToken = request.reason === 'availability_takeover'
      ? db.prepare("SELECT owner_launch_token AS token FROM endpoints WHERE id = ? AND state IN ('takeover_pending', 'idle')").get(request.endpoint_id)?.token
      : mintLaunchToken();
    if (!launchToken) {
      // The handoff moved before launch: the endpoint left the takeover the
      // reconciler decided and no token is left to present. A new takeover is
      // never decided for the same message, so this request can never launch
      // as a takeover. Nothing was launched, so nothing is spent: its claim is
      // handed back and the request becomes the ordinary successor wake of the
      // same message, or, when the endpoint is not resumable at all, retires so
      // later mail is not held behind it. (Holding it for a pause instead
      // looped forever and kept later mail from being the representative.)
      const moved = settleMovedTakeover(db, { request, token: claim.token, now });
      logTakeoverRelaunchDecision(context, {
        request, decision: moved.decision, attempt: claim.attemptCount - 1, cause: 'handoff_moved', attempt_spent: false,
        ...(moved.reason ? { reason: moved.reason } : {}),
      });
      summary.skipped += 1;
      continue;
    }
    const launch = scheduledResumeRender(context, { decided, request, invocation, hostedVehicle, launchToken, cwd, now, summary, ops: { childEnv, failRequest, surfaceLaunchFailure, stageTerminalFailureNotice, tellSendersNotWoken, releaseExhaustedTakeover } }); if (!launch) continue;
    const custodyCapture = captureLaunchCustody(db, request.endpoint_id, launchToken);
    if (invocation.debugFile) prepareResumeDebugLog(invocation.debugFile, logger, request.id);
    // A Copilot wake's shown body rides a private file Academy reads; the stamp follows that file (wake_prompt_file.mjs).
    const briefFile = writeWakeBriefFile({ stateRoot: context.stateRoot, logger, requestId: request.id, text: invocation.briefFile });
    if (!hostedVehicle) stampBriefLaunch(db, { endpointId: request.endpoint_id, prompt: briefFile ? invocation.briefFile : invocation.prompt, launchToken });
    if (wake && invocation.form === 'resume') invocation = { ...invocation, prompt: wakeStdin(db, request, claim) };
    const output = openChildOutputCapture(context, request.id, request.runtime);
    let child;
    try {
      child = spawnFn(launch.command, launch.args, { cwd: launch.cwd, env: withBriefFile({ ...launch.env }, briefFile), // the plan's env plus only the brief file
        // Detached so a resumed agent session outlives a daemon restart:
        // the session is the user's work, not the daemon's subprocess.
        detached: true,
        stdio: ['pipe', output.fd ?? 'ignore', 'pipe'],
      });
      lowerWokenRunPriority(child, { logger, requestId: request.id });
    } catch (err) {
      removeWakePromptFile(briefFile); takeChildOutputResult(context, output, request.id);
      if (request.reason === 'availability_takeover') {
        endAvailabilityAttempt(context, { request, token: claim.token, now, cause: 'spawn_error' });
        summary.failed += 1;
        logger?.error({ event: 'availability_takeover_spawn_failed', resume_request_id: request.id, runtime: request.runtime, message: err.message });
        continue;
      }
      failRequest(db, { requestId: request.id, now });
      stageTerminalFailureNotice(context, { requestId: request.id });
      summary.failed += 1;
      // LC-R01: a supervised spawn error is positive death evidence for
      // the exact captured custody — the launch never happened, so nothing
      // newer can own it unless recovery moved it (new attempt row), which
      // the reconciler's obligation CAS fences. The evidence names the
      // RECORDED generation at capture time (see captureLaunchCustody): an
      // errored launch could never have triggered its own stamping seam.
      if (
        reconcileSupervisedEvidence(context, {
          endpointId: request.endpoint_id,
          evidenceKind: 'spawn_error',
          ...spawnErrorEvidence(custodyCapture),
        }).decided
      )
        summary.custody_losses += 1;
      if (!hostedVehicle && existingChildCwd(request.authority_reference) === null) endForGoneCwd(context, { request });
      else endUnstartable(context, request);
      logger?.error({
        event: 'resume_spawn_failed',
        resume_request_id: request.id,
        runtime: request.runtime,
        command: invocation.command,
        retryable: false,
        message: err.message,
      });
      continue;
    }

    const liveChild = {
      requestId: request.id, endpointId: request.endpoint_id, runtime: request.runtime, reason: request.reason, pid: child.pid ?? null,
      startedAtMs: now.getTime(), claimToken: claim.token, windowMs: confirmationWindowMs, held: false,
      sessionId: request.session_id, vehicle: hostedVehicle ? HOSTED_QUEUE_VEHICLE : 'child', hostedQueue: null, capture: custodyCapture,
    };
    const untrackChild = trackResumeChild(context, request.endpoint_id, liveChild);

    // A missing binary (`claude` not installed) arrives here, not as a
    // throw: it is a terminal, non-retryable failure of this request and
    // never a daemon crash.
    child.on?.('error', (err) => {
      removeWakePromptFile(briefFile); untrackChild();
      takeChildOutputResult(context, output, request.id);
      try {
        if (request.reason === 'availability_takeover') {
          endAvailabilityAttempt(context, { request, token: claim.token, now: clock(), cause: 'spawn_error' });
          logger?.error({ event: 'availability_takeover_spawn_failed', resume_request_id: request.id, runtime: request.runtime, message: err.message });
          return;
        }
        failRequest(db, { requestId: request.id });
        stageTerminalFailureNotice(context, { requestId: request.id });
        // The recorded-generation rule of the throw path above applies here
        // identically: a missing binary never started, so it never stamped.
        reconcileSupervisedEvidence(context, {
          endpointId: request.endpoint_id,
          evidenceKind: 'spawn_error',
          ...spawnErrorEvidence(custodyCapture),
        });
        if (!hostedVehicle && existingChildCwd(request.authority_reference) === null) endForGoneCwd(context, { request });
        else endUnstartable(context, request);
        logger?.error({
          event: 'resume_spawn_failed',
          resume_request_id: request.id,
          runtime: request.runtime,
          command: invocation.command,
          retryable: false,
          message: err.message,
        });
      } catch (failure) {
        logger?.error({ event: 'resume_spawn_failure_unrecorded', resume_request_id: request.id, message: failure.message });
      }
    });
    // A supervised child exit is positive death evidence only when it is
    // not a plain end of turn (decideSupervisedExit): the captured
    // generation fences it against any newer adoption, and the reconciler's
    // obligation CAS makes an exit after an already-terminal result a
    // zero-write loser. Transport retry is separately fenced by the exact
    // claim token; a failed child need not consume its remaining lease.
    let childStderr = '';
    child.stderr?.on?.('data', (chunk) => { childStderr = `${childStderr}${String(chunk)}`.slice(-16_384); });
    child.on?.('exit', (code, signal) => {
      removeWakePromptFile(briefFile);
      if (hostedVehicle && code === 0 && signal == null) {
        // `codex queue` exited 0: the app-server accepted the brief and will
        // run it as the session's next turn. This is not the session
        // exiting, so the claim and the in-flight guard stay until
        // settleHostedQueues sees a receipt, the host letting go, or the
        // hold running out.
        takeChildOutputResult(context, output, request.id);
        resetQueueFailureCounters(context, request.id);
        liveChild.hostedQueue = { queuedAtMs: clock().getTime() };
        logger?.info({
          event: 'resume_hosted_queue_accepted',
          params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason },
          result: { decision: 'queued_to_app_server', pid: child.pid ?? null, hold_ms: HOSTED_QUEUE_HOLD_MS },
          status: 'ok',
        });
        return;
      }
      untrackChild();
      endClaimHold(context, liveChild, clock());
      const unavailable = exactSessionUnavailableDiagnostic({ runtime: request.runtime, form: invocation.form, sessionId: request.session_id, stderr: childStderr });
      const providerResult = takeChildOutputResult(context, output, request.id);
      const exited = code !== 0 || Boolean(signal) || unavailable;
      const limitExit = exited ? holdLimitedLaunch(context, { request, token: claim.token, rateLimited: !unavailable && limitRefused(childExitDiagnostic(childStderr, unavailable, providerResult), providerResult), resetsAtMs: providerResult?.resets_at ?? null, now: clock(), settle: () => settleSupervisedFailure(db, { endpointId: request.endpoint_id, capture: custodyCapture }), evidence: exitEvidence(custodyCapture), capture: custodyCapture }) : null;
      const failed = exited && limitExit !== 'held';
      const diagnostic = failed ? childExitDiagnostic(childStderr, unavailable, providerResult) : null;
      logger?.info({
        event: 'resume_child_exited', resume_request_id: request.id, pid: child.pid, code, signal,
        ...(failed ? { diagnostic, stderr_tail: stderrTail(childStderr) } : {}),
        ...(providerResult ? { provider_result: providerResult } : {}),
      });
      try {
        if (hostedVehicle) {
          // The app-server could not take the brief (for example a thread an
          // IDE or pane hosts over stdio, which the managed daemon behind `codex
          // queue` does not know). The session is alive and hosted, so this is
          // neither a failure of the session nor a reason to spend the retry
          // budget (a second writer is refused, and eight instant retries would
          // strand the message): the attempt is handed back and the request
          // re-evaluated after a growing pause, as for a refused launch. A
          // refusal that keeps coming is not transient, though (a stdio-hosted
          // thread refuses `codex queue` for as long as it is open): at the
          // bound the request ends visibly and its message stays unread.
          const nowMs = clock().getTime();
          const streak = noteWriterConflict(context, request, nowMs);
          // Only the classified "No active session" refusal says an app holds
          // the thread, so only it counts toward the refusal limit. Anything
          // else (a reset connection, a permission error) keeps its own clock.
          const refusal = classifyQueueRefusal(childStderr);
          const refusalStreaks = contextMap(queueRefusalStreaks, context);
          const failureSince = contextMap(queueFailureSince, context);
          let refusals = refusalStreaks.get(request.id) ?? 0;
          if (refusal === 'no_active_session') {
            refusals += 1;
            refusalStreaks.set(request.id, refusals);
          } else if (!failureSince.has(request.id)) {
            failureSince.set(request.id, nowMs);
          }
          const unclassifiedForMs = failureSince.has(request.id) ? nowMs - failureSince.get(request.id) : 0;
          const terminalReason = refusal === 'no_active_session' && refusals >= HOSTED_QUEUE_REFUSAL_LIMIT
            ? CODEX_QUEUE_REFUSED
            : refusal !== 'no_active_session' && unclassifiedForMs >= HOSTED_QUEUE_FAILURE_WINDOW_MS
              ? CODEX_QUEUE_FAILED
              : null;
          const held = terminalReason ? null : holdUnspentAttempt(db, { requestId: request.id, token: claim.token, now: clock(), delayMs: hostedConflictDelayMs(streak), outcome: 'hosted_backoff' });
          const ended = terminalReason !== null && endHostedRequest(context, { request, token: claim.token, reason: terminalReason, now: clock() });
          if (terminalReason) {
            resetQueueFailureCounters(context, request.id);
            if (ended) summary.failed += 1;
          }
          logger?.warn({
            event: 'resume_hosted_queue_failed', resume_request_id: request.id, endpoint_id: request.endpoint_id, code, signal, diagnostic, refusal,
            attempt_spent: false, failures_in_a_row: refusals, limit: HOSTED_QUEUE_REFUSAL_LIMIT,
            unclassified_for_ms: unclassifiedForMs, unclassified_window_ms: HOSTED_QUEUE_FAILURE_WINDOW_MS,
            terminal: Boolean(ended), ...(terminalReason ? { terminal_reason: terminalReason } : {}),
            ...(held ? { delay_ms: held.delay_ms, retry_at: held.retry_at } : {}),
          });
          return;
        }
        if (failed && invocation.form === 'resume' && isThreadWriterConflict(childStderr, request.session_id)) {
          // Codex refused a second writer: a live app-server hosts this
          // thread. That is not a failure of the session and not a reason to
          // spend the retry budget; the attempt is handed back and the request
          // re-evaluated after a growing pause, now knowing it is hosted.
          const nowMs = clock().getTime();
          const streak = noteWriterConflict(context, request, nowMs);
          const held = holdUnspentAttempt(db, { requestId: request.id, token: claim.token, now: clock(), delayMs: hostedConflictDelayMs(streak), outcome: 'hosted_backoff' });
          const decision = {
            decision: 'held_session_hosted', cause: 'thread_writer_conflict', attempt_spent: false, conflicts_in_a_row: streak,
            ...(held ? { attempt: held.attempt, delay_ms: held.delay_ms, retry_at: held.retry_at } : {}),
          };
          if (request.reason === 'availability_takeover') {
            const { decision: name, ...rest } = decision;
            logTakeoverRelaunchDecision(context, { request, decision: name, ...rest });
          } else {
            logger?.info({ event: 'resume.hosted_session', params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, runtime: request.runtime, request_reason: request.reason }, result: decision, status: 'ok' });
          }
          return;
        }
        if (request.reason === 'availability_takeover') {
          summary.failed += Number(endAvailabilityAttempt(context, { request, token: claim.token, now: clock(), cause: failed ? 'child_failed' : 'exited_without_receipt', limit: { rateLimited: failed && limitRefused(diagnostic, providerResult), unavailable, resetsAtMs: providerResult?.resets_at ?? null } })?.state === 'failed');
          return;
        }
        let failure = null; let carried = [];
        if (failed) {
          const authenticationFailed = diagnostic === 'authentication_failed';
          failure = failSupervisedAttempt(db, { requestId: request.id, token: claim.token, unavailable, authenticationFailed, rateLimited: limitRefused(diagnostic, providerResult), resetsAtMs: providerResult?.resets_at ?? null, terminalReason: diagnostic === COPILOT_SESSION_UNAVAILABLE ? diagnostic : null, now: clock(), logger });
          if (failure) {
            if (failure.state === 'failed') summary.failed += 1;
            if (failure.state === 'backoff') {
              logger?.warn({ event: 'resume_retry_scheduled', resume_request_id: request.id, attempt: failure.attempt, delay_ms: failure.delay_ms, retry_at: failure.retry_at, diagnostic, ...(failure.cause ? { cause: failure.cause, resets_at: failure.resets_at, attempt_spent: false } : {}) });
            }
            const settled = settleSupervisedFailure(db, {
              endpointId: request.endpoint_id,
              capture: custodyCapture,
            });
            let notices = [];
            if (authenticationFailed) {
              // The user hears at the first refusal, once per conversation
              // the sequence carries, not after the last retry.
              const sequence = carriedSequence(db, { requestId: request.id, messageIds });
              if (failure.state === 'failed') { endSequenceSiblings(db, { siblings: sequence.siblings }); carried = sequence.siblings; }
              notices = stageSequenceNotices(context, sequence);
              if (failure.state === 'failed') {
                logger?.info({ event: 'resume_sequence_ended', resume_request_id: request.id, diagnostic, ended_requests: sequence.siblings.length });
              }
            } else if (failure.state === 'failed') {
              notices = [stageTerminalFailureNotice(context, { requestId: request.id })].filter(Boolean);
              if (failure.reason === USAGE_LIMIT_REASON) noticeSenderOfGoneCwd(context, request, USAGE_LIMIT_NOTICE);
            }
            if (failure.state === 'failed') {
              logger?.info({ event: 'resume_terminal_failure_settled', resume_request_id: request.id, endpoint_repaired: settled.repaired, notice_staged: notices.length > 0 });
            }
            logger?.warn({ event: 'resume_child_failure_decided', resume_request_id: request.id, ...failure });
          }
        }
        const exitDecision = decideSupervisedExit(db, { endpointId: request.endpoint_id, failed, unavailable, terminal: failure?.state === 'failed' || limitExit === 'expired' });
        let endpointSettled = false;
        if (exitDecision.retainsCustody) {
          // A busy row whose Stop never reached the daemon would otherwise
          // never be resumable again: the same exact-launch CAS as a failed
          // exit parks it, and no obligation is touched.
          if (exitDecision.openOwnedWork > 0) endpointSettled = settleSupervisedFailure(db, { endpointId: request.endpoint_id, capture: custodyCapture }).repaired;
          // A session that took its brief then died is resumed quietly; a launch whose own request is retried (failure) is judged only for holders already cut off once.
          const evidence = exitEvidence(custodyCapture);
          summary.custody_losses += settleHolderDeath(context, { endpointId: request.endpoint_id, generation: evidence.observedProcessGeneration, capture: custodyCapture, source: 'supervised_exit', now: clock(), died: exitDecision.rule === 'abnormal_exit_resumable_session' && exitDecision.openOwnedWork > 0, onlyRetried: Boolean(failure), close: (capturedNodes) => reconcileSupervisedEvidence(context, { endpointId: request.endpoint_id, evidenceKind: 'supervised_exit', ...evidence, capturedNodes, notifyRequester: !replacementComing(db, request.endpoint_id) }).decided });
        } else if (reconcileSupervisedEvidence(context, { endpointId: request.endpoint_id, evidenceKind: limitExit === 'expired' ? 'usage_limit_expired' : 'supervised_exit', ...exitEvidence(custodyCapture), notifyRequester: !replacementComing(db, request.endpoint_id) }).decided) {
          summary.custody_losses += 1;
        }
        logger?.info({
          event: 'custody.supervised_exit.decision',
          params: { resume_request_id: request.id, endpoint_id: request.endpoint_id, exit_code: code, signal: signal ?? null, exit_failed: failed },
          result: { rule: exitDecision.rule, custody: exitDecision.retainsCustody ? 'retained' : 'death_evidence_submitted', open_owned_work: exitDecision.openOwnedWork, endpoint_settled: endpointSettled },
          status: 'ok',
        });
        if (failed) surfaceLaunchFailure(context, { requestId: request.id, reason: launchExitReason(diagnostic) });
        // A login refusal ends the wakes its brief carried too: their senders are told the same.
        if (failure?.state === 'failed' && !failure.replacement) for (const ended of [request, ...carried]) tellSendersNotWoken(context, { ...request, message_id: ended.message_id }, { reason: 'launch_failed', cause: failure.reason === USAGE_LIMIT_REASON ? 'its provider usage limit stayed in force for 24 hours (reason: usage_limit)' : `it could not start (reason: ${launchExitReason(diagnostic)})` });
      } catch (failure) {
        logger?.error({ event: 'custody_loss_reconciliation_failed', resume_request_id: request.id, message: failure.message });
      }
    });

    // EVERY child gets EOF on stdin. Every vector reads its brief from this
    // pipe: the resume vectors (`-p` with no positional prompt, codex's
    // trailing `-`) and the run host (cli/run_host.mjs), which reads the
    // brief to EOF before it starts the agent and writes it through the
    // runtime adapter. The pipe is always 'pipe', never 'ignore', so there
    // is one stdio shape and one code path, and the EPIPE guard below covers
    // it: an ended pipe gives the child immediate EOF.
    if (child.stdin) {
      // A child that died before reading its brief must not take the
      // daemon down with an unhandled EPIPE.
      child.stdin.on?.('error', (err) => logger?.warn({ event: 'resume_brief_write_failed', resume_request_id: request.id, message: err.message }));
      try {
        if (invocation.prompt !== null) child.stdin.write(invocation.prompt);
        child.stdin.end();
      } catch (err) {
        logger?.warn({ event: 'resume_brief_write_failed', resume_request_id: request.id, message: err.message });
      }
    }
    child.unref?.();

    summary.spawned += 1;
    logger?.info({
      event: 'resume_spawned',
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      // Which proof made the endpoint resumable (item 42 C): an
      // interactive session resumed headlessly keeps its launch mode.
      resume_path: resumePath,
      endpoint_launch_mode: endpointLaunchMode,
      principal_id: request.principal_id,
      message_id: request.message_id,
      runtime: request.runtime,
      form: invocation.form,
      // F34: `app_server_queue` is a brief handed to the app-server that hosts
      // the session; `child` is a process the daemon started for it.
      vehicle: hostedVehicle ? HOSTED_QUEUE_VEHICLE : 'child',
      command: invocation.command,
      // The full vector, because it is frozen template text plus one
      // substituted slot: this line is the operator's (and the
      // integration test's) evidence of WHICH vector was used, and the
      // `--resume` vs `exec resume` inversion is the regression it
      // exists to catch (helm resume_session.mjs:196-198).
      args: invocation.args,
      pid: child.pid,
      cwd,
      attempt: claim.attemptCount,
      lease_expires_at: claim.leaseExpiresAt,
      // Which launch this is. The endpoint row records the token of the
      // launch whose session owns it, so these two lines together are how
      // an operator reads a collision: two launches, one recorded owner.
      launch_token: launchToken,
      ...(invocation.debugFile ? { debug_file: invocation.debugFile } : {}),
    });
    if (request.reason === 'availability_takeover') {
      logTakeoverRelaunchDecision(context, { request, decision: 'relaunch', attempt: claim.attemptCount, pid: child.pid ?? null });
    }
  }

  return summary;
}

/**
 * Starts the tick against a running daemon context. The interval is
 * unref'd: it never holds the process open by itself, and `stop()` clears
 * it. Overlapping passes are impossible — the pass is synchronous — but
 * `running` guards against a re-entrant call from a future async change.
 */
export function startResumer(context, { env = process.env, spawnFn = spawn, busyLineSweep = runBusyLineSweep, pushLiveRuns = pushToLiveRuns } = {}) {
  const settings = resolveResumerSettings(env);
  // Startup evidence only: each tick captures its own snapshot (names as of daemon start).
  const startupRegistry = context.runtimeRegistry ?? createRuntimeRegistry({ stateRoot: context.stateRoot });

  // Async jobs run after the sync tick, each behind its own in-flight guard: a slow push pass never
  // delays the busy-line sweep, and neither job ever overlaps itself.
  const asyncJobs = [
    { name: 'busy_line_sweep', everyMs: BUSY_LINE_SWEEP_MS, lastStartedAt: -Infinity, inFlight: false, run: () => busyLineSweep(context) },
    { name: 'push_to_live_runs', everyMs: 0, lastStartedAt: -Infinity, inFlight: false, run: () => pushLiveRuns(context) },
  ];
  const runAsyncStep = () => {
    const now = Date.now();
    for (const job of asyncJobs.filter((j) => !j.inFlight && now - j.lastStartedAt >= j.everyMs)) {
      job.inFlight = true;
      job.lastStartedAt = now; // a failed job waits its full interval, then retries
      (async () => {
        try {
          await job.run();
        } catch (err) {
          context.logger?.error({ event: 'resumer_async_job_failed', job: job.name, message: err.message, stack: err.stack });
        }
      })().finally(() => {
        job.inFlight = false;
      });
    }
  };

  const runTick = (liveRuntimes) => {
    try {
      runResumerTick(context, { spawnFn, leaseMs: settings.leaseMs, spawnLeaseMs: settings.spawnLeaseMs, liveRuntimes });
    } catch (err) {
      context.logger?.error({ event: 'resume_tick_failed', message: err.message, stack: err.stack });
    }
    runAsyncStep();
  };
  const homeAware = homeAwareTick(context, runTick);
  const tick = homeAware.tick;
  const timer = setInterval(tick, settings.tickMs);
  timer.unref?.();
  const stopWake = onHostProbeLanded(context, tick); // a landed holder probe is read now, whatever the tick spacing

  context.logger?.info({
    event: 'resumer_started',
    tick_ms: settings.tickMs,
    lease_ms: settings.leaseMs,
    spawn_lease_ms: settings.spawnLeaseMs,
    runtimes: startupRegistry.list().filter((record) => record.resumeStrategy === 'daemon').map((record) => record.id).join(','),
  });
  return { settings, stop: () => { homeAware.stop(); clearInterval(timer); stopWake(); } };
}
