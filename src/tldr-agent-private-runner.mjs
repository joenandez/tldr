#!/usr/bin/env node

// This private scheduler is not a messaging CLI. It only bridges the verified
// AgentMail surface to the registered Tightbeam email route.
import "./lib/node_sqlite_warning.mjs";
import { createHash } from "node:crypto";
import { realpathSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  MAX_OUTBOUND_DELIVERIES_PER_POLL,
  OUTBOUND_SEND_BUDGET_MS,
  drainOutboundDeliveries,
} from "./lib/outbound_drain.mjs";
import { inboxKeyRefusal } from "./lib/daemon_broker_inbox_key.mjs";
import { fail, output, parseArgs } from "./lib/json_io.mjs";
import { resolveDaemonCommandScope } from "./lib/tldr_agent_daemon_scope.mjs";
import { tldrAgentPhaseTimeout } from "./lib/tldr_agent_daemon_phase_timeouts.mjs";

export { MAX_OUTBOUND_DELIVERIES_PER_POLL, OUTBOUND_SEND_BUDGET_MS };

const CHANNEL_POLL_VERB = "__tldr-agent-channel-poll";

const DEFAULT_OUTBOUND_TIMEOUT_MS = 120000;
// outbound: the ordinary drain, tier 2 only. answer: the answer lane's drain, tier 1
// only, no inbox. (Tier 0 notices have their own warm child, email_notice_child.mjs.) No mode:
// every tier and the inbox, for a one-shot run.
const MODES = new Set(["outbound", "inbound", "answer"]);
const MODE_TIER = { outbound: 2, answer: 1 };

// With the inbound result, the failed tick keeps both sides' counts and causes
// (the same { inbound, outbound } details an inbound failure reports).
export function reportOutboundFailure(outbound, inbound = undefined) {
  if (outbound?.ok !== false || outbound.code === "claim_unavailable") return;
  throw Object.assign(new Error("Tightbeam email delivery failed"), {
    code: outbound.error || outbound.code || "email_delivery_failed",
    details: inbound === undefined ? outbound : { inbound, outbound },
  });
}

// Item 41: the daemon kills the poll child at its phase timeout, counted from
// the spawn. The inbox poll gets that deadline so its one list retry never
// pushes the tick past it. Outside the daemon no such timeout applies.
export function pollTickDeadlineMs({
  env = process.env,
  startedAtMs = performance.timeOrigin,
} = {}) {
  if (env.HELM_DAEMON !== "1") return null;
  return (
    startedAtMs +
    tldrAgentPhaseTimeout("inbox_poll", {
      phaseTimeoutMs: env.HELM_DAEMON_PHASE_TIMEOUT_MS,
    })
  );
}

// The outbound child runs on its own daemon lane with its own timeout.
function outboundTickDeadlineMs({
  env = process.env,
  startedAtMs = performance.timeOrigin,
} = {}) {
  if (env.HELM_DAEMON !== "1") return null;
  const timeoutMs = Number(env.HELM_DAEMON_OUTBOUND_TIMEOUT_MS);
  return (
    startedAtMs + (timeoutMs > 0 ? timeoutMs : DEFAULT_OUTBOUND_TIMEOUT_MS)
  );
}

function outboundErrorCode(rawCode) {
  return rawCode === "invalid_claimed_delivery"
    ? "tightbeam_invalid_claimed_delivery"
    : "tightbeam_delivery_failed";
}

function withScope(scope, data = {}) {
  return {
    scope_id: scope.scope_id,
    cwd: scope.cwd,
    storage_root: scope.storage_root,
    ...data,
  };
}

async function assertPrivateRuntimeEnabled() {
  const { assertLifecycleDesiredStateAllowsStart, assertLifecycleHomeSafe } =
    await import("./lib/tldr_agent_lifecycle_store.mjs");
  assertLifecycleDesiredStateAllowsStart();
  assertLifecycleHomeSafe();
}

// One poll child is one tick. Its Tightbeam calls share one payload
// verification (item 38 option E; see tightbeam_verified_runtime.mjs).
export async function loadPollDependencies() {
  const [email, channel, adapter, verified] = await Promise.all([
    import("./lib/transports/email.mjs"),
    import("./lib/tightbeam_channel.mjs"),
    import("./lib/tightbeam_email_adapter.mjs"),
    import("./lib/tightbeam_verified_runtime.mjs"),
  ]);
  return {
    channel: channel.createTightbeamChannel({
      run: verified.createTickVerifiedTightbeamRun(),
    }),
    createAdapter: adapter.createTightbeamEmailAdapter,
    pollInbox: email.pollInbox,
    send: email.emailTransport.send,
  };
}

// The inbound poll of a strict channel lease ends at TLDR_CHANNEL_LEASE_DEADLINE_MS
// (set by the daemon from leases.json): none starts after it, a running one is
// held to it. null when no lease deadline applies.
export function leaseDeadlineFor(mode, env = process.env) {
  const ms = Number(env.TLDR_CHANNEL_LEASE_DEADLINE_MS);
  const inbound = mode !== "outbound" && mode !== "answer";
  return inbound && Number.isFinite(ms) && ms > 0 ? ms : null;
}

export async function pollChannel({
  scope,
  dependencies = null,
  mode = undefined,
  deadlineMs = undefined,
  env = process.env,
}) {
  const leaseEndMs = leaseDeadlineFor(mode, env);
  // A lease that has ended, or (macOS) a bound inbox the broker no longer has, ends the poll before it
  // starts; the lease is checked again after the async verification.
  const expired = () => leaseEndMs !== null && Date.now() >= leaseEndMs;
  const skipped = expired()
    ? "lease_expired"
    : ((await inboxKeyRefusal(mode, env, dependencies)) ??
      (expired() ? "lease_expired" : null));
  if (skipped) {
    process.stderr.write(
      `${JSON.stringify({ event: "channel_lease_gate", status: "warn", params: { channel: "email" }, result: { action: "poll_not_started", reason: skipped === "lease_expired" ? "lease_deadline_passed" : skipped } })}\n`,
    );
    // A skip, never an ok inbound result: the daemon must not count it as a poll.
    return withScope(scope, { skipped });
  }
  if (mode !== undefined && !MODES.has(mode)) {
    throw Object.assign(new Error(`Unknown channel poll mode: ${mode}`), {
      code: "invalid_mode",
      details: {
        remediation: "Use --mode outbound, --mode inbound or --mode answer.",
      },
    });
  }
  const doOutbound = mode !== "inbound";
  const doInbound = mode !== "outbound" && mode !== "answer";
  const baseDeadlineMs =
    deadlineMs === undefined
      ? mode === "outbound" || mode === "answer"
        ? outboundTickDeadlineMs()
        : pollTickDeadlineMs()
      : deadlineMs;
  const tickDeadlineMs =
    leaseEndMs === null
      ? baseDeadlineMs
      : Math.min(baseDeadlineMs ?? leaseEndMs, leaseEndMs);
  await (
    dependencies?.assertPrivateRuntimeEnabled || assertPrivateRuntimeEnabled
  )();
  const loaded = dependencies ? dependencies : await loadPollDependencies();
  const channel = loaded.channel;
  const preflight = await channel.preflight();
  if (preflight?.ok !== true) {
    throw Object.assign(
      new Error(preflight?.error?.remediation || "Tightbeam preflight failed"),
      {
        code: preflight?.error?.code || "tightbeam_preflight_failed",
        details: {
          remediation:
            preflight?.error?.remediation || "Tightbeam preflight failed",
        },
      },
    );
  }
  let replyBindingDigest = null;
  const withBinding = (outbound) => ({
    ...outbound,
    ...(replyBindingDigest
      ? { reply_binding_digest: `sha256:${replyBindingDigest}` }
      : {}),
  });
  const adapter = loaded.createAdapter({ channel, send: loaded.send });
  // Outbound draining is caught in full: a claim that cannot be sent must
  // never stop the inbound poll from running on this tick.
  const drained = doOutbound
    ? await drainOutboundDeliveries({
        adapter,
        deadlineMs: tickDeadlineMs,
        tier: MODE_TIER[mode],
        onReplyBindingRecorded: ({ claim }) => {
          // The poll receipt proves that a delivery claim produced an opaque
          // binding without exporting the bearer token outside the adapter.
          replyBindingDigest = createHash("sha256")
            .update(claim.reply_binding)
            .digest("hex");
        },
      })
    : null;
  const inbound = doInbound
    ? await loaded.pollInbox({
        scope,
        dispatch: true,
        deadlineMs: tickDeadlineMs,
        tightbeamInbound: {
          findThreadBinding: channel.findThreadBinding,
          publishInboundEmail: channel.publishInboundEmail,
        },
      })
    : undefined;
  const { counts: tickCounts, lastFailure, thrown, timings } = drained || {};
  // Only the answer lane's tick reports timings (its daemon event logs them).
  const counts = mode === "answer" ? { ...tickCounts, timings } : tickCounts;
  const outbound = !drained
    ? undefined
    : thrown
      ? {
          ok: false,
          error: outboundErrorCode(thrown.code),
          ...counts,
        }
      : lastFailure
        ? {
            ok: false,
            error: outboundErrorCode(lastFailure.error),
            delivery_id: lastFailure.delivery_id,
            ...(lastFailure.code === "claim_failed"
              ? {
                  cause: "claim_failed",
                  tightbeam_code: lastFailure.tightbeam_code ?? null,
                }
              : {}),
            ...counts,
          }
        : { ok: true, ...counts };
  if (!doInbound) {
    reportOutboundFailure(outbound);
    return withScope(scope, { outbound: withBinding(outbound) });
  }
  reportOutboundFailure(outbound, inbound);
  if (!inbound?.ok) {
    throw Object.assign(
      new Error(
        inbound?.hint || outbound?.error || "Tightbeam email channel failed",
      ),
      {
        code: inbound?.error || outbound?.error || "inbound_poll_failed",
        details: { inbound, outbound },
      },
    );
  }
  return withScope(scope, {
    inbound,
    ...(outbound ? { outbound: withBinding(outbound) } : {}),
  });
}

export async function runPrivateRunner(argv = process.argv.slice(2)) {
  const { positionals, flags } = parseArgs(argv);
  const command = positionals[0] || "";
  const pretty = Boolean(flags.pretty);
  const scope = resolveDaemonCommandScope({
    cwd:
      flags.scope || flags.cwd || process.env.HELM_SCOPE_CWD || process.cwd(),
  });
  if (command !== CHANNEL_POLL_VERB) {
    fail(
      "private",
      "command_removed",
      "This command is not part of tldr;.",
      withScope(scope),
      pretty,
    );
    return 2;
  }
  try {
    output(
      command,
      true,
      await pollChannel({ scope, mode: flags.mode }),
      [],
      pretty,
    );
    return 0;
  } catch (error) {
    fail(
      command,
      error?.code || "runtime_error",
      error?.details?.remediation || "tldr; channel bridge failed.",
      withScope(scope, error?.details || {}),
      pretty,
    );
    return Number(error?.exitCode || 1);
  }
}

const isMain = (() => {
  if (!process.argv[1]) return false;
  try {
    return (
      realpathSync(process.argv[1]) ===
      realpathSync(fileURLToPath(import.meta.url))
    );
  } catch {
    return resolve(process.argv[1]) === fileURLToPath(import.meta.url);
  }
})();
if (isMain) process.exitCode = await runPrivateRunner();

export const _internals = Object.freeze({ CHANNEL_POLL_VERB });
