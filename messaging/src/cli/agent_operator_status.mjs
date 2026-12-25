// `agent status --operator`: one work (`--work <id>`), or many in one process
// (`--work` repeated) over one client. Split from agent_operator.mjs.

import { AgentCommandError, runAgentCommand } from "./agent_commands.mjs";
import { deriveSessionState, ownerFacts } from "./agent_sessions.mjs";

// No caller: nothing is "you", so waiting-on reads "them" and no offer is pending.
const NO_CALLER = Object.freeze({
  principal_id: null,
  endpoint_id: null,
  process_generation: null,
  session_id: null,
});

const holderOwner = (endpoints, holder) => {
  const row =
    holder &&
    endpoints.find((endpoint) => endpoint.endpoint_id === holder.endpoint_id);
  const facts = row ? ownerFacts(row, deriveSessionState(row).state) : {};
  return {
    owner_alive: facts.owner_alive ?? null,
    activity: facts.activity ?? null,
  };
};

// How long the staged result can hold the work, so a refused cancel is never a dead end.
function stagedLine(staged) {
  const bound = staged.unbounded_reason
    ? `no give-up (${staged.unbounded_reason}): ${staged.unblocked_by}`
    : `gives up at ${staged.gives_up_at}, next retry ${staged.next_retry_at}`;
  return `staged result ${staged.message_id}: delivery ${staged.delivery_id} ${staged.delivery_state}, attempts ${staged.attempts}; ${bound}`;
}

function operatorLine(result) {
  const wakes = result.wakes;
  return [
    `updated_at: ${result.updated_at}`,
    `last_progress_at: ${result.last_progress_at}`,
    `held_until: ${result.held_until}`,
    `wakes: ${wakes.since_progress} since progress, next ${wakes.next_at}, last reason ${wakes.last_reason}`,
    `attention: ${result.attention}`,
    ...(result.staged_resolution?.delivery_id
      ? [stagedLine(result.staged_resolution)]
      : []),
    ...(result.holder
      ? [
          `holder owner_alive: ${result.holder.owner_alive}, activity: ${result.holder.activity}`,
        ]
      : []),
  ].join("\n");
}

export async function operatorStatus(client, command) {
  let operator = null;
  let endpoints = [];
  // The ordinary status read, with the operator extension asked for on the one lifecycle.view it already makes.
  const spy = {
    async request(op, payload) {
      const reply = await client.request(
        op,
        op === "lifecycle.view" ? { ...payload, operator: true } : payload,
      );
      if (op === "lifecycle.view")
        operator = reply.chains?.[0]?.operator ?? null;
      if (op === "endpoint.list") endpoints = reply.endpoints ?? [];
      return reply;
    },
  };
  let result;
  try {
    result = await runAgentCommand(spy, NO_CALLER, command);
  } catch (error) {
    if (
      error?.code === "malformed_request" &&
      /"operator"/.test(error.message ?? "")
    ) {
      throw new AgentCommandError(
        "daemon_too_old",
        "the running daemon predates agent status --operator; restart it on the current build",
        { details: { daemon_message: error.message } },
      );
    }
    throw error;
  }
  if (!operator)
    throw new AgentCommandError(
      "operator_facts_unavailable",
      "the daemon returned no operator facts for this work",
    );
  const { staged_resolution: operatorStaged, ...operatorFacts } = operator;
  const merged = {
    ...result,
    ...operatorFacts,
    // Always present, from an older daemon too.
    last_failure: operatorFacts.last_failure ?? null,
    // The plain view's staged_resolution keeps its fields; the operator's timing facts join it.
    staged_resolution: operatorStaged
      ? { ...result.staged_resolution, ...operatorStaged }
      : (result.staged_resolution ?? null),
    ...(result.holder
      ? {
          holder: {
            ...result.holder,
            ...holderOwner(endpoints, result.holder),
          },
        }
      : {}),
  };
  return { ...merged, rendered: `${result.rendered}\n${operatorLine(merged)}` };
}

const BATCH_CONCURRENCY = 4;

// endpoint.list answers the same for every work of a batch: read it once.
function sharingEndpointList(client) {
  const reads = new Map();
  return {
    request(op, payload) {
      if (op !== "endpoint.list") return client.request(op, payload);
      const key = JSON.stringify(payload);
      if (!reads.has(key)) reads.set(key, client.request(op, payload));
      return reads.get(key);
    },
  };
}

// One batch row, and its text for the view without --json.
const errorRead = (workId, code, message) => ({
  row: { work_id: workId, ok: false, error: { code, message } },
  text: `error ${code}: ${message}`,
});

async function readWork(client, command, workId) {
  try {
    const { rendered, ...result } = await operatorStatus(client, {
      ...command,
      workId,
    });
    return { row: { work_id: workId, ok: true, result }, text: rendered };
  } catch (error) {
    return errorRead(
      workId,
      error?.code ?? "error",
      error?.message ?? String(error),
    );
  }
}

// `expiry` settles when `ms` pass (never without `ms`); `passed` says it did.
function startDeadline(ms) {
  const deadline = { passed: false };
  deadline.expiry = new Promise((resolve) => {
    if (!ms) return;
    deadline.timer = setTimeout(() => {
      deadline.passed = true;
      resolve();
    }, ms);
  });
  return deadline;
}

// `run` over `items`, at most `lanes` at a time, answers in the items' order.
async function inLanes(items, lanes, run) {
  const answers = new Array(items.length);
  let next = 0;
  const lane = async () => {
    while (next < items.length) {
      const index = next++;
      answers[index] = await run(items[index]);
    }
  };
  await Promise.all(Array.from({ length: lanes }, lane));
  return answers;
}

/**
 * `agent status --work a --work b --operator`: every work over one client, in
 * the order given. `--timeout` is one deadline for the whole batch, the
 * connect included: works not read when it passes are `timeout` rows.
 */
export async function operatorStatusBatch(
  openClient,
  command,
  { concurrency = BATCH_CONCURRENCY } = {},
) {
  const { workIds, deadlineMs, ...single } = command;
  const deadline = startDeadline(deadlineMs);
  const late = (workId) =>
    errorRead(
      workId,
      "timeout",
      `agent status timed out after ${deadlineMs} ms before this work was read`,
    );
  let client;
  try {
    // A connect that lands after the deadline is dropped at once.
    const connecting = openClient().then((opened) => {
      if (deadline.passed) opened.destroy?.();
      else client = opened;
    });
    await Promise.race([connecting, deadline.expiry]);
    const shared = client && sharingEndpointList(client);
    const reads = await inLanes(workIds, concurrency, async (workId) =>
      deadline.passed
        ? late(workId)
        : Promise.race([
            readWork(shared, single, workId),
            deadline.expiry.then(() => late(workId)),
          ]),
    );
    return {
      works: reads.map((read) => read.row),
      rendered: reads
        .map(({ row, text }) => `work_id: ${row.work_id}\n${text}`)
        .join("\n\n"),
    };
  } finally {
    clearTimeout(deadline.timer);
    // Past the deadline a request may still be pending: do not wait for the daemon.
    if (deadline.passed) client?.destroy?.();
    else await client?.close();
  }
}

export async function runStatusBatch(command, openClient, log) {
  const startedAt = Date.now();
  const params = {
    verb: "status",
    works: command.workIds.length,
    timeout_ms: command.deadlineMs ?? null,
  };
  try {
    const result = await operatorStatusBatch(openClient, command);
    const errors = result.works.filter((row) => !row.ok);
    log({
      event: "agent_operator",
      params,
      result: {
        read: result.works.length - errors.length,
        failed: errors.map((row) => ({
          work_id: row.work_id,
          code: row.error.code,
        })),
      },
      status: "ok",
      latency_ms: Date.now() - startedAt,
    });
    return result;
  } catch (error) {
    log({
      event: "agent_operator",
      params,
      result: { code: error?.code ?? "error", message: error?.message },
      status: "error",
      latency_ms: Date.now() - startedAt,
      ...(process.env.TIGHTBEAM_HOOK_DEBUG ? { stack: error?.stack } : {}),
    });
    throw error;
  }
}
