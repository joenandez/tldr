// `agent nudge --work <w> --operator --body <text> [--key <k>] [--timeout <ms>]` (acad-48 T4): from
// outside any session, the operator writes a note to the work's current holder in the work's thread. The
// daemon delivers it like any message (an idle or dead holder is resumed) and moves no custody.

import os from "node:os";

import { AgentCommandError, workChain } from "./agent_commands.mjs";

const shortId = (id) =>
  String(id ?? "")
    .replace(/^cnv_/, "")
    .slice(0, 8);

export async function operatorNudge(client, command) {
  const chain = await workChain(client, command.workId);
  const operator = os.userInfo().username;
  let result;
  try {
    result = await client.request("lifecycle.operator_nudge", {
      root_obligation_id: chain.root_obligation_id,
      body: command.body,
      operator,
      ...(command.key === undefined ? {} : { key: command.key }),
    });
  } catch (error) {
    if (error?.details?.reason === "work_closed")
      throw new AgentCommandError("work_closed", error.message, {
        details: error.details,
        next_action: `agent status --work ${chain.root_obligation_id} --operator --json`,
      });
    throw error;
  }
  return {
    outcome: "committed",
    work_id: result.root_obligation_id,
    thread_id: result.conversation_id,
    message_id: result.message_id,
    holder_endpoint_id: result.holder_endpoint_id,
    deliveries: result.deliveries,
    idempotent_replay: result.idempotent_replay,
    operator,
    confirmation: [
      result.idempotent_replay ? "Already nudged" : "Nudged",
      ...(chain.subject ? [chain.subject] : []),
      shortId(result.conversation_id),
      `operator ${operator}`,
    ].join(" · "),
  };
}
