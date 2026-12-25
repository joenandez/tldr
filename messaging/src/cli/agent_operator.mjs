// Operator verbs outside a session (drive-liveness T5):
// `agent status --work <id> --operator`, `agent cancel --work <id> --operator
// --reason <text>`, and `agent show --message <id> --operator`. Same trust as `agent sessions` without a caller: the same
// user, over the local socket, with the state root's credentials. Nothing here
// registers a session.

import os from "node:os";

import { AgentCommandError, workChain } from "./agent_commands.mjs";
import { operatorInterrupt } from "./agent_events.mjs";
import { operatorNudge } from "./agent_nudge.mjs";
import { operatorStatus, runStatusBatch } from "./agent_operator_status.mjs";
import { operatorSupersede } from "./agent_supersede.mjs";

export {
  operatorStatus,
  operatorStatusBatch,
} from "./agent_operator_status.mjs";

/** Runs `run()` but fails with a named timeout when `command.deadlineMs` passes first. */
export function withDeadline(command, run) {
  if (!command.deadlineMs) return run();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      const verb = command.command;
      reject(
        new AgentCommandError(
          "timeout",
          `agent ${verb} timed out after ${command.deadlineMs} ms${verb === "cancel" ? "; the cancel may have been applied, so check agent status --work before retrying" : ""}`,
          {
            details: { timeout_ms: command.deadlineMs },
          },
        ),
      );
    }, command.deadlineMs);
    run()
      .then(resolve, reject)
      .finally(() => clearTimeout(timer));
  });
}

export async function operatorCancel(client, command) {
  const chain = await workChain(client, command.workId);
  const operator = os.userInfo().username;
  let result;
  try {
    result = await client.request("lifecycle.operator_cancel", {
      root_obligation_id: chain.root_obligation_id,
      reason: command.reason,
      operator,
    });
  } catch (error) {
    if (error?.details?.reason === "work_closed") {
      throw new AgentCommandError("work_closed", error.message, {
        details: error.details,
        next_action: `agent status --work ${chain.root_obligation_id} --operator --json`,
      });
    }
    throw error;
  }
  const subject =
    typeof chain.subject === "string" && chain.subject.trim().length > 0
      ? [chain.subject]
      : [];
  return {
    outcome: "committed",
    work_id: result.root_obligation_id,
    thread_id: result.conversation_id,
    work_status: result.work_status,
    cancelled_wakes: result.cancelled_wakes,
    operator,
    reason: result.reason,
    confirmation: [
      "Cancelled",
      ...subject,
      `operator ${operator}`,
      `stopped ${result.cancelled_wakes} wake(s)`,
    ].join(" · "),
  };
}

/** One message by id, read-only: origin, time, body, thread. Never marks it received. */
export async function operatorShow(client, command) {
  let message;
  try {
    message = await client.request("message.operator_show", {
      message_id: command.messageId,
    });
  } catch (error) {
    if (error?.details?.reason === "message_not_found")
      throw new AgentCommandError("message_not_found", error.message, {
        details: { message_id: command.messageId },
      });
    if (error?.details?.reason === "message_ambiguous")
      throw new AgentCommandError("message_ambiguous", error.message, {
        details: {
          prefix: error.details.prefix,
          count: error.details.count,
        },
      });
    if (/unknown operation: message\.operator_show/.test(error?.message ?? ""))
      throw new AgentCommandError(
        "daemon_too_old",
        "the running daemon predates agent show --operator; restart it on the current build",
        { details: { daemon_message: error.message } },
      );
    throw error;
  }
  const { message_id, origin, created_at, body, conversation_id } = message;
  return {
    message_id,
    origin,
    created_at,
    body,
    conversation_id,
    rendered: `${message_id} · ${origin} · ${created_at} · thread ${conversation_id}\n${body}`,
  };
}

const OPERATOR_VERBS = {
  cancel: operatorCancel,
  interrupt: operatorInterrupt,
  nudge: operatorNudge,
  show: operatorShow,
  status: operatorStatus,
  supersede: operatorSupersede,
};

/** Builds its own client (the verb is session-less), runs the verb, logs the boundary, and always closes the client. */
export async function runOperatorVerb(command, openClient, log = () => {}) {
  if (command.workIds) return runStatusBatch(command, openClient, log);
  const startedAt = Date.now();
  const params = {
    verb: command.command,
    work_id: command.workId,
    message_id: command.messageId ?? null,
    by_work_id: command.byWorkId ?? null,
    timeout_ms: command.deadlineMs ?? null,
  };
  let client;
  try {
    client = await openClient();
    const result = await OPERATOR_VERBS[command.command](client, command);
    log({
      event: "agent_operator",
      params,
      result: {
        work_status: result.work_status ?? result.outcome,
        origin: result.origin,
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
  } finally {
    await client?.close();
  }
}
