// tldr-40: an Academy wake runs on the runtime the agent's home names now, never the stored one: a moved home gets a
// cold replacement on the live runtime, an unreadable one defers, a refused one ends the wake.

import { tightbeamRecipeCommand } from "../cli/package_context.mjs";
import { generateId, shortId } from "../protocol/ids.mjs";
import { withTransaction } from "./db.mjs";
import {
  retireAbandonedRequest,
  routeExistingMessage,
} from "./ops/claims_shared.mjs";
import { RUNTIME_SWITCHED } from "./ops/recovery_context.mjs";
import { HOST_UNKNOWN_WINDOW_MS, seedReplacement } from "./resumer.mjs";
import { homeKey, isDirectory } from "./runtime_home_lookup.mjs";

const MAX_REMEMBERED = 500;
export const UNRESOLVABLE_HOME = "runtime_unresolvable";

// Bounded: past the cap the oldest entry goes (Set and Map both iterate oldest first), so a long-lived daemon never grows them.
function evictOldest(collection) {
  if (collection.size > MAX_REMEMBERED)
    collection.delete(collection.keys().next().value);
}

// Once per request until its lookup answers.
function firstTime(context, name, request) {
  const seen = (context[name] ??= new Set());
  const first = !seen.has(request.id);
  seen.add(request.id);
  evictOldest(seen);
  return first;
}

const forgetRequest = (context, request) => {
  context.runtimeLookupWarned?.delete(request.id);
  context.runtimeLookupMissed?.delete(request.id);
};

// A usable answer ends the home's failure clock too; a refusal keeps it, so the home's other queued posts end at the same deadline.
const forget = (context, request) => {
  forgetRequest(context, request);
  context.runtimeLookupFailedAt?.delete(
    homeKey(request.academy_agent_name, request.authority_reference),
  );
};

const logFields = (request, error) => ({
  endpoint_id: request.endpoint_id,
  resume_request_id: request.id,
  agent: request.academy_agent_name,
  stored_runtime: request.runtime,
  code: error?.code ?? null,
  message: error?.message ?? "unknown runtime",
});

// Anything but a definitive answer (spawn error, timeout, crash, garbage): the wake stays pending and is looked up again next
// tick. A home that stays broken for HOST_UNKNOWN_WINDOW_MS (the resumer's existing "evidence cannot be had" window, counted from
// its first failed lookup of that home in this daemon, so every queued post on it ends together) fails visibly instead of looping.
function deferLookup(context, request, { error, now }) {
  const failing = (context.runtimeLookupFailedAt ??= new Map());
  const home = homeKey(request.academy_agent_name, request.authority_reference);
  if (!failing.has(home)) failing.set(home, now.getTime());
  evictOldest(failing);
  if (now.getTime() - failing.get(home) >= HOST_UNKNOWN_WINDOW_MS)
    return refuseHome(context, request, error);
  if (firstTime(context, "runtimeLookupWarned", request))
    context.logger?.warn({
      event: "resumer.runtime_lookup_failed",
      ...logFields(request, error),
      status: "deferred",
    });
  return "defer";
}

// The directory said no (unknown agent, draft, home changed) or names a runtime tldr does not know: no retry fixes it.
function refuseHome(context, request, error) {
  forgetRequest(context, request);
  context.logger?.warn({
    event: "resumer.runtime_lookup_refused",
    ...logFields(request, error),
    status: "failed",
  });
  return "terminal";
}

// The brief lead for a runtime-switch replacement's launch (read the thread first), or null for any other request.
export function runtimeSwitchWake(db, request) {
  if (request.reason !== "recovery_replacement") return null;
  const row = db
    .prepare(
      `SELECT r.conversation_id AS conversation_id
         FROM resume_requests r JOIN resume_requests original ON original.id = r.replacement_for_request_id
        WHERE r.id = ? AND original.replacement_failure_reason = ?`,
    )
    .get(request.id, RUNTIME_SWITCHED);
  if (!row) return null;
  const thread = shortId(row.conversation_id);
  return {
    briefLead: `This thread was already in progress on another runtime and now continues with you. Before you act, read the thread for context: run \`${tightbeamRecipeCommand()} agent thread --thread ${thread}\` (its earlier messages are also in your session-start recovery context).\n\n`,
  };
}

// A switched thread keeps its first runtime's principal, so every Academy wake must say so or its hook derives a new one.
export function academyPrincipalRef(db, request) {
  if (!request.academy_agent_name) return null;
  return (
    db
      .prepare(
        "SELECT external_principal_ref AS ref FROM principals WHERE id = ?",
      )
      .get(request.principal_id)?.ref ?? null
  );
}

// The old endpoint never wakes again: its custody moves, attempts superseded as recovery does (old closes, next generation opens).
function moveHeldWork(db, { from, to, now }) {
  const held = db
    .prepare(
      "SELECT * FROM obligations WHERE custodian_endpoint_id = ? AND status = 'open'",
    )
    .all(from);
  for (const obligation of held) {
    if (obligation.role !== "attempt") {
      db.prepare(
        "UPDATE obligations SET custodian_endpoint_id = ?, generation = generation + 1, updated_at = ? WHERE id = ?",
      ).run(to, now, obligation.id);
      continue;
    }
    db.prepare(
      "UPDATE obligations SET status = 'closed', resolution = 'superseded', resolution_replacement_id = ?, resolution_source = ?, updated_at = ? WHERE id = ?",
    ).run(obligation.parent_id, RUNTIME_SWITCHED, now, obligation.id);
    const generation =
      db
        .prepare(
          "SELECT MAX(generation) AS n FROM obligations WHERE parent_id = ? AND role = 'attempt'",
        )
        .get(obligation.parent_id).n + 1;
    db.prepare(
      `INSERT INTO obligations (id, conversation_id, parent_id, role, status, generation, accountable_principal_id, custodian_endpoint_id, created_at, updated_at)
       VALUES (?, ?, ?, 'attempt', 'open', ?, ?, ?, ?, ?)`,
    ).run(
      generateId("obligation"),
      obligation.conversation_id,
      obligation.parent_id,
      generation,
      obligation.accountable_principal_id,
      to,
      now,
      now,
    );
  }
  // The new endpoint has no session yet: its expectations carry none until adoption stamps them (restampMovedExpectations).
  const move = (sql) => db.prepare(sql).run(to, from);
  move(
    "UPDATE conversations SET starter_owner_endpoint_id = ? WHERE starter_owner_endpoint_id = ?",
  );
  move(
    "UPDATE conversations SET target_owner_endpoint_id = ? WHERE target_owner_endpoint_id = ?",
  );
  move(
    "UPDATE reply_bindings SET target_endpoint_id = ?, source_provider_session_id = NULL, source_process_generation = NULL WHERE target_endpoint_id = ? AND state = 'active'",
  );
  move(
    "UPDATE reply_waits SET endpoint_id = ?, provider_session_id = NULL, process_generation = NULL WHERE endpoint_id = ? AND state IN ('pending_delivery', 'eligible')",
  );
  return held.length;
}

// 'busy' when the wake stopped being launchable between the early checks and this transaction; null when abandoned.
function admitRuntimeSwitch(db, { requestId, runtime, now, launchable }) {
  return withTransaction(db, () => {
    const request = db
      .prepare("SELECT * FROM resume_requests WHERE id = ?")
      .get(requestId);
    if (request?.state !== "pending" || !launchable()) return "busy";
    const endpointId = generateId("endpoint");
    const replacementId = generateId("resume_request");
    db.prepare(
      `INSERT INTO endpoints
        (id, principal_id, authority_name, provider_session_id, state, runtime, launch_mode, authority_reference, academy_agent_name, academy_permission_mode, created_by_app_id, created_at, updated_at)
       SELECT ?, principal_id, authority_name, NULL, 'dead', ?, launch_mode, authority_reference, academy_agent_name, academy_permission_mode, created_by_app_id, ?, ?
         FROM endpoints WHERE id = ?`,
    ).run(endpointId, runtime, now, now, request.endpoint_id);
    // A thread may have no root, so the delivery carries no obligation: the same typed route, no source.
    const routed = routeExistingMessage(db, {
      messageId: request.message_id,
      endpointId,
      subjectId: request.endpoint_id,
      routeReason: null,
      sourceObligationId: null,
      now,
    });
    if (routed === null) {
      db.prepare("DELETE FROM endpoints WHERE id = ?").run(endpointId);
      return null;
    }
    db.prepare(
      "UPDATE resume_requests SET state = 'failed', replacement_failure_reason = ?, updated_at = ? WHERE id = ?",
    ).run(RUNTIME_SWITCHED, now, requestId);
    const superseded = seedReplacement(db, {
      request,
      endpointId,
      replacementId,
      now,
    });
    return {
      replacementId,
      endpointId,
      moved_obligation_count: moveHeldWork(db, {
        from: request.endpoint_id,
        to: endpointId,
        now,
      }),
      ...superseded,
    };
  });
}

// The trigger message was abandoned on its dead holder, so it is never delivered late. Retire the request like
// admitReplacement does and end it, so the endpoint's next pending request becomes its representative and switches.
function retireAbandoned(context, request, now) {
  const retired = retireAbandonedRequest(context.db, {
    request,
    now: now.toISOString(),
    logger: context.logger,
  });
  if (retired)
    context.db
      .prepare(
        "UPDATE resume_requests SET state = 'failed', updated_at = ? WHERE id = ? AND state = 'pending'",
      )
      .run(now.toISOString(), request.id);
  return "defer";
}

function switchRuntime(
  context,
  { request, storedId, liveId, now, launchable },
) {
  const admitted = admitRuntimeSwitch(context.db, {
    requestId: request.id,
    runtime: liveId,
    now: now.toISOString(),
    launchable,
  });
  if (admitted === "busy") return "defer";
  if (!admitted) return retireAbandoned(context, request, now);
  context.logger?.info({
    event: "resumer.runtime_switch",
    endpoint_id: request.endpoint_id,
    resume_request_id: request.id,
    replacement_endpoint_id: admitted.endpointId,
    from: storedId,
    to: liveId,
    moved_delivery_count: admitted.moved_delivery_count,
    moved_obligation_count: admitted.moved_obligation_count,
    status: "ok",
  });
  return "switched";
}

// Why a wake cannot go on yet: its lookup has not answered, answered with a failure, or named a runtime tldr lacks.
function verdictFor(context, request, { live, now }) {
  if (!live) {
    // Pending since the lookups ran (a scheduled wake, a successor, an arrival): looked up next tick.
    if (firstTime(context, "runtimeLookupMissed", request))
      context.logger?.debug({
        event: "resumer.runtime_lookup_pending",
        ...logFields(request),
        status: "waits_for_next_tick",
      });
    return "defer";
  }
  if (live.error)
    return live.error.definitive
      ? refuseHome(context, request, live.error)
      : deferLookup(context, request, { error: live.error, now });
  return refuseHome(
    context,
    request,
    Object.assign(new Error(`unknown runtime ${live.runtime}`), {
      code: "unknown_runtime",
    }),
  );
}

/**
 * Decides one Academy wake against the live home runtime: 'same' (launch as stored), 'defer' (leave the
 * request pending), 'switched' (replaced by a cold endpoint on the live runtime) or 'terminal' (the home
 * can never be resolved; the caller ends the request). `launchable` is asked again inside the switch's
 * transaction, so a wake that stopped being launchable is never switched.
 */
export function checkHomeRuntime(
  context,
  { request, liveRuntimes, registry, now, launchable },
) {
  if (!isDirectory(request.authority_reference)) return "same";
  const live = liveRuntimes.get(
    homeKey(request.academy_agent_name, request.authority_reference),
  );
  const liveId = live?.runtime ? registry.get(live.runtime)?.id : null;
  if (!liveId) return verdictFor(context, request, { live, now });
  forget(context, request);
  const storedId = registry.get(request.runtime)?.id ?? request.runtime;
  return liveId === storedId
    ? "same"
    : switchRuntime(context, { request, storedId, liveId, now, launchable });
}
