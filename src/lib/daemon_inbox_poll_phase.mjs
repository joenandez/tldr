import { existsSync } from "node:fs";

import { isTldrAgentPollOnlyDaemon } from "./tldr_agent_daemon_mode.mjs";
import {
  runInboxPollChild,
  runOutboundDrainChild,
} from "./daemon_child_commands.mjs";
import {
  refreshBrokerInboxKey,
  skippedByChild,
} from "./daemon_broker_inbox_key.mjs";
import { PLACEHOLDER_INBOX, emailPollGate } from "./daemon_channel_lease.mjs";
import { reservePollPhase } from "./daemon_inbox_poll_scheduler.mjs";
import { getHelmHome } from "./helm_home.mjs";
import { resolveTldrAgentScope } from "./store.mjs";

function readTldrAgentPollConfigDefault() {
  return Object.freeze({
    inbox_id: "aegis-protected-bound-inbox",
    inbox_email: "aegis-protected-bound-inbox",
  });
}

export function resolveInboxTarget({
  scopes,
  daemonInstanceId,
  defaultEmailConfigPath,
  readEmailConfig,
  appendActivityEvent,
  pollOnly = isTldrAgentPollOnlyDaemon(),
  readTldrAgentPollConfig = readTldrAgentPollConfigDefault,
}) {
  const configPath = defaultEmailConfigPath();
  const legacyConfigured = !pollOnly && existsSync(configPath);
  const config = pollOnly
    ? readTldrAgentPollConfig()
    : legacyConfigured
      ? readEmailConfig()
      : null;
  const configured = pollOnly ? Boolean(config) : legacyConfigured;
  const activeScopes =
    scopes.length > 0
      ? scopes
      : pollOnly
        ? [resolveTldrAgentScope({ cwd: getHelmHome() })]
        : [];
  if (!configured || activeScopes.length === 0) {
    return {
      skip: {
        action: "skipped",
        reason: configured ? "no_registered_scopes" : "email_not_configured",
      },
    };
  }
  const targetScope = activeScopes[0];
  const inboxId = config?.inbox_id || config?.inbox_email || null;
  if (!inboxId) {
    appendActivityEvent({
      event_type: "daemon_inbox_poll_scheduler",
      daemon_instance_id: daemonInstanceId,
      scope_id: targetScope.scope_id,
      cwd: targetScope.cwd,
      metadata: { skipped: true, reason: "missing_inbox_key" },
    });
    return { skip: { action: "skipped", reason: "missing_inbox_key" } };
  }
  return { targetScope, inboxId };
}

// Retained poll-child phase extracted from the inherited mail-phase module so
// that module stays within its historical size ratchet.
export async function runInboxPollChildPhase({
  scopes,
  schedulerScriptPath,
  daemonInstanceId,
  signal,
  childTimeoutMs,
  defaultEmailConfigPath,
  readEmailConfig,
  inboxPollScheduler,
  emitInboxPollSchedulerSkip,
  appendActivityEvent,
  runInboxPoll = runInboxPollChild,
  pollOnly,
  readTldrAgentPollConfig,
  lease = {}, // { stateRoot, now, log }: test seam for the relay state dir and clock
}) {
  const release = reservePollPhase(inboxPollScheduler);
  if (!release) return { action: "skipped", reason: "poll_skipped_in_flight" };
  try {
    const target = resolveInboxTarget({
      scopes,
      daemonInstanceId,
      defaultEmailConfigPath,
      readEmailConfig,
      appendActivityEvent,
      pollOnly,
      readTldrAgentPollConfig,
    });
    if (target.skip) return target.skip;
    const { targetScope, inboxId } = target;
    const decision = inboxPollScheduler.nextDecision(inboxId);
    if (inboxId === PLACEHOLDER_INBOX)
      await refreshBrokerInboxKey({ ...lease, due: () => decision.shouldPoll });
    // Strict only once the connector has seen a lease; otherwise always allowed.
    const gate = emailPollGate(inboxId, lease);
    if (!gate.allowed) return { action: "skipped", reason: "lease_elsewhere" };
    if (!decision.shouldPoll && decision.reason === "poll_skipped_in_flight") {
      emitInboxPollSchedulerSkip({
        daemonInstanceId,
        targetScope,
        inboxId,
        decision,
      });
      return { action: "skipped", reason: "poll_skipped_in_flight" };
    }
    if (!decision.shouldPoll)
      return { action: "skipped", reason: decision.reason || "poll_not_due" };
    return runScheduledPoll({
      inboxId,
      targetScope,
      schedulerScriptPath,
      daemonInstanceId,
      signal,
      childTimeoutMs,
      decision,
      inboxPollScheduler,
      appendActivityEvent,
      runInboxPoll,
      leaseDeadlineMs: gate.deadlineMs,
      inboxKey: gate.inboxKey,
      lease,
    });
  } finally {
    release();
  }
}

async function runScheduledPoll({
  inboxId,
  targetScope,
  schedulerScriptPath,
  daemonInstanceId,
  signal,
  childTimeoutMs,
  decision,
  inboxPollScheduler,
  appendActivityEvent,
  runInboxPoll,
  leaseDeadlineMs,
  inboxKey,
  lease,
}) {
  const startedAt = Date.now();
  const started = inboxPollScheduler.recordPollStarted(inboxId, {
    atMs: startedAt,
    catchUpReason: decision.catchUpReason,
  });
  try {
    const child = await runInboxPoll({
      schedulerScriptPath,
      scope: targetScope,
      daemonInstanceId,
      signal,
      dispatchCaptured: true,
      timeoutMs: childTimeoutMs,
      leaseDeadlineMs,
      inboxKey,
    });
    if (!child.ok) {
      // A tick can fail after inbound mail was already polled (an outbound
      // failure is reported last); its envelope still carries those counts.
      throw Object.assign(new Error(child.error || "inbox poll child failed"), {
        code: child.error_code || null,
        // The diagnostics allowlist drops unknown child codes and stderr goes
        // to /dev/null, so this class is what records why a tick failed.
        reasonCode: child.timed_out
          ? "poll_child_timeout"
          : child.abort_source
            ? "poll_child_aborted"
            : "poll_child_failed",
        inbound: child.data?.inbound || null,
        outbound: child.data?.outbound || null,
      });
    }
    const data = child.data || {};
    const skipped = skippedByChild(data, lease.stateRoot);
    if (skipped) return skipped;
    // pollChannel nests the inbound counts beside the outbound result.
    const inbound = data.inbound || {};
    const candidateFound =
      Number(inbound.fresh || 0) > 0 || Number(inbound.written || 0) > 0;
    appendActivityEvent({
      event_type: "daemon_inbox_poll_tick",
      daemon_instance_id: daemonInstanceId,
      scope_id: targetScope.scope_id,
      cwd: targetScope.cwd,
      metadata: {
        ok: Boolean(inbound.ok),
        error: inbound.error || null,
        fetched: inbound.fetched ?? 0,
        fresh: inbound.fresh ?? 0,
        written: inbound.written ?? 0,
        skipped_duplicates: inbound.skipped_duplicates ?? 0,
        errors: Array.isArray(inbound.errors) ? inbound.errors.length : 0,
        latency_ms: Date.now() - startedAt,
        inbox_id: inboxId,
        next_poll_at: new Date(started.nextPollAtMs).toISOString(),
        delivered: data.outbound?.delivered ?? 0,
        failed: data.outbound?.failed ?? 0,
        // Item 41: a read that recovered on its one in-tick retry.
        retried: inbound.list_retries ?? 0,
      },
    });
    return pollResult(inbound, started, candidateFound);
  } catch (err) {
    process.stderr.write(`helm daemon inbox poll failed: ${err.message}\n`);
    appendActivityEvent({
      event_type: "daemon_inbox_poll_tick_failed",
      daemon_instance_id: daemonInstanceId,
      scope_id: targetScope.scope_id,
      cwd: targetScope.cwd,
      error_code: err.code || null,
      reason_code: err.reasonCode || "poll_child_failed",
      metadata: {
        error: err.message,
        latency_ms: Date.now() - startedAt,
        inbox_id: inboxId,
        next_poll_at: new Date(started.nextPollAtMs).toISOString(),
        ...(err.inbound
          ? {
              fetched: err.inbound.fetched ?? 0,
              fresh: err.inbound.fresh ?? 0,
              written: err.inbound.written ?? 0,
              // Item 41: why the inbox read failed (allowlisted enums and
              // numbers; see inboxListFailureCause in transports/email.mjs).
              // Absent keys stay absent: the count projection reads null as 0.
              ...Object.fromEntries(
                ["cause", "broker_code", "bridge_ms", "bridge_exit_code"]
                  .filter((key) => (err.inbound[key] ?? null) !== null)
                  .map((key) => [key, err.inbound[key]]),
              ),
              retried: err.inbound.list_retries ?? 0,
            }
          : {}),
        // Item 49: an outbound failure the tick reports (a failed claim) is
        // counted like any other; its cause wins, as its code is error_code.
        ...(err.outbound
          ? {
              delivered: err.outbound.delivered ?? 0,
              failed: err.outbound.failed ?? 0,
              ...(err.outbound.cause ? { cause: err.outbound.cause } : {}),
            }
          : {}),
      },
    });
    return {
      action: "failed",
      reason: err?.message || String(err),
      catch_up_reason: started.catchUpReason || null,
    };
  } finally {
    inboxPollScheduler.recordPollFinished(inboxId);
  }
}

function pollResult(data, started, candidateFound) {
  return {
    action: "polled",
    catch_up_reason: started.catchUpReason || null,
    fetched: Number(data.fetched) || 0,
    fresh: Number(data.fresh) || 0,
    written: Number(data.written) || 0,
    errors: Array.isArray(data.errors) ? data.errors.length : 0,
    candidate_found: candidateFound,
    last_seen_timestamp: data.last_seen_timestamp || null,
    last_polled_at: data.last_polled_at || null,
    next_poll_at: new Date(started.nextPollAtMs).toISOString(),
  };
}

// Outbound lane: no due gate, only an own in-flight key so it never overlaps
// itself. It never feeds poll health; only the inbound result stamps that.
// answerOnly is the answer email lane's drain (tier 1): its own key, so a hung
// ordinary drain never holds it, and its own events. An idle tick is silent.
export async function runOutboundDrainChildPhase({
  scopes,
  schedulerScriptPath,
  daemonInstanceId,
  signal,
  childTimeoutMs,
  defaultEmailConfigPath,
  readEmailConfig,
  inboxPollScheduler,
  appendActivityEvent,
  runOutboundDrain = runOutboundDrainChild,
  pollOnly,
  readTldrAgentPollConfig,
  answerOnly = false,
}) {
  const target = resolveInboxTarget({
    scopes,
    daemonInstanceId,
    defaultEmailConfigPath,
    readEmailConfig,
    appendActivityEvent,
    pollOnly,
    readTldrAgentPollConfig,
  });
  if (target.skip) return target.skip;
  const { targetScope } = target;
  const key = `${target.inboxId}:${answerOnly ? "outbound_answer" : "outbound"}`;
  const tickEvent = answerOnly
    ? "daemon_email_answer_tick"
    : "daemon_outbound_tick";
  if (
    inboxPollScheduler.nextDecision(key).reason === "poll_skipped_in_flight"
  ) {
    return { action: "skipped", reason: "poll_skipped_in_flight" };
  }
  const startedAt = Date.now();
  inboxPollScheduler.recordPollStarted(key, { atMs: startedAt });
  const event = (event_type, extra) =>
    appendActivityEvent({
      event_type,
      daemon_instance_id: daemonInstanceId,
      scope_id: targetScope.scope_id,
      cwd: targetScope.cwd,
      ...extra.top,
      metadata: {
        ...extra.metadata,
        latency_ms: Date.now() - startedAt,
        inbox_id: target.inboxId,
      },
    });
  const counts = (outbound) => ({
    attempted: outbound?.attempted ?? 0,
    delivered: outbound?.delivered ?? 0,
    failed: outbound?.failed ?? 0,
    released: outbound?.released ?? 0,
    stopped_for_deadline: Boolean(outbound?.stopped_for_deadline),
  });
  try {
    const child = await runOutboundDrain({
      schedulerScriptPath,
      scope: targetScope,
      daemonInstanceId,
      signal,
      timeoutMs: childTimeoutMs,
      answerOnly,
    });
    const outbound = child.data?.outbound || null;
    if (!child.ok) {
      throw Object.assign(
        new Error(child.error || "outbound drain child failed"),
        {
          code: child.error_code || null,
          reasonCode: child.timed_out
            ? "poll_child_timeout"
            : child.abort_source
              ? "poll_child_aborted"
              : "poll_child_failed",
          outbound,
        },
      );
    }
    const idle = answerOnly && !outbound?.attempted && outbound?.ok !== false;
    if (!idle)
      event(tickEvent, {
        metadata: {
          ok: Boolean(outbound?.ok),
          error: outbound?.error || null,
          ...counts(outbound),
          ...outbound?.timings,
        },
      });
    return { action: "drained", ...counts(outbound) };
  } catch (err) {
    process.stderr.write(`helm daemon outbound drain failed: ${err.message}\n`);
    event(`${tickEvent}_failed`, {
      top: {
        error_code: err.code || null,
        reason_code: err.reasonCode || "poll_child_failed",
      },
      metadata: {
        error: err.message,
        ...counts(err.outbound),
        ...err.outbound?.timings,
        ...(err.outbound?.cause ? { cause: err.outbound.cause } : {}),
      },
    });
    return { action: "failed", reason: err?.message || String(err) };
  } finally {
    inboxPollScheduler.recordPollFinished(key);
  }
}
