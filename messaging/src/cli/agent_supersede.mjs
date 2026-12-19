// `agent supersede --work <old> --by <new> --operator [--timeout <ms>]` (acad-48 T3): from outside any
// session, the operator links closed work to the open work that replaces it, so the old requester's
// `agent send --thread <old thread>` reaches the new holder. Same trust and shape as `agent cancel --operator`.

import os from "node:os";

import { AgentCommandError, workChain } from "./agent_commands.mjs";

const label = (chain) =>
  typeof chain.subject === "string" && chain.subject.trim().length > 0
    ? [chain.subject]
    : [];

export async function operatorSupersede(client, command) {
  const oldChain = await workChain(client, command.workId);
  const newChain = await workChain(client, command.byWorkId);
  const operator = os.userInfo().username;
  let result;
  try {
    result = await client.request("lifecycle.supersede", {
      old_root_obligation_id: oldChain.root_obligation_id,
      new_root_obligation_id: newChain.root_obligation_id,
      operator,
    });
  } catch (error) {
    if (error?.code === "supersede_not_allowed")
      throw new AgentCommandError("supersede_not_allowed", error.message, {
        details: error.details,
        next_action: `agent status --work ${error.details?.reason === "old_open" ? oldChain.root_obligation_id : newChain.root_obligation_id} --operator --json`,
      });
    throw error;
  }
  return {
    outcome: "committed",
    work_id: result.old_root_obligation_id,
    superseded_by: result.new_root_obligation_id,
    thread_id: result.conversation_id,
    operator,
    idempotent_replay: result.idempotent_replay,
    confirmation: [
      result.idempotent_replay ? "Already superseded" : "Superseded",
      ...label(oldChain),
      `by ${label(newChain)[0] ?? result.new_root_obligation_id}`,
      `operator ${operator}`,
    ].join(" · "),
  };
}
