// `agent request --parent-work <work>` (acad-48 T1), CLI side: the flag, the open effect's field, the
// status field. The daemon decides whether the caller may name that work (parent_work.mjs).

// Diagnostics go to stderr only under TIGHTBEAM_HOOK_DEBUG, like the other agent CLI logs; they never change the result.
function debugLog(fields) {
  if (!process.env.TIGHTBEAM_HOOK_DEBUG) return;
  process.stderr.write(
    `${JSON.stringify({ component: "tightbeam-agent", ...fields })}\n`,
  );
}

/** The flag's value: undefined when absent; a blank one is a usage error (`fail` throws). */
export function parseParentWork(value, fail) {
  if (value === undefined) return undefined;
  return value.trim() || fail("--parent-work must not be blank");
}

/** The open effect's field, and the same field the action-id replay lookup compares. */
export const parentWorkEffect = (command) =>
  command.parentWork ? { parent_work_id: command.parentWork } : {};

/** `status --work` shows the parent the work was opened under, when it has one. */
export const parentWorkStatus = (chain) =>
  chain.parent_work_id ? { parent_work_id: chain.parent_work_id } : {};

/**
 * `request --parent-work`: ask the daemon whether the caller holds the parent before anything is
 * registered or opened (a placeholder agent, a conversation). Advisory: the commit-time gate decides, so a
 * daemon without the read, or a failed one, lets the request go on to it. `refusal` builds the error.
 */
export async function preflightParentWork({
  client,
  session,
  command,
  refusal,
  log = debugLog,
}) {
  if (!command.parentWork) return;
  let answer;
  try {
    answer = await client.request("work.holder_check", {
      principal_id: session.principal_id,
      endpoint_id: session.endpoint_id,
      process_generation: session.process_generation,
      parent_work_id: command.parentWork,
    });
  } catch (error) {
    log({
      event: "parent_work.preflight",
      params: { parent_work_id: command.parentWork },
      result: { code: error?.code ?? "error", message: error?.message },
      status: "unchecked",
    });
    return;
  }
  if (answer?.holds === false)
    throw refusal(
      "only the session holding that work (or its resume lineage) may name it as a parent",
    );
}
