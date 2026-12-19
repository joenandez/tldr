// `agent reply` on a user request with work still out with a delegate (ac-jfv.332): delegate --to, or
// a request opened with --parent-work. The reply cannot be the result: before the ack it is the ack,
// after it it is refused with the verbs that keep the request open. The delegate's report wakes the
// holder to send the result.
import { AgentCommandError } from "./agent_commands.mjs";
import { ackPending } from "./agent_reply_flow.mjs";

const hasOpenChildWork = (chain) =>
  (chain.delegations ?? []).some((node) => node.status === "open") ||
  (chain.open_child_work_ids ?? []).length > 0;

function refuseOverOpenDelegation(chain) {
  const work = chain.root_obligation_id;
  throw new AgentCommandError(
    "reply_policy_unavailable",
    `work you delegated on this request is still open, so a reply cannot close it yet. Answer the user's new message with agent update --work ${work} --body "<answer>", report a new time with agent update --work ${work} --kind slip --eta <time> --body "<why>", or wait and agent complete --work ${work} --body "<result>" when the result is in.`,
  );
}

/** The reply run as the ack when child work is open and the ack is owed; null with no open child work. */
export async function replyOverOpenChildWork(
  { runOnce, client, session },
  command,
  chain,
) {
  if (!hasOpenChildWork(chain)) return null;
  if (!ackPending(chain)) refuseOverOpenDelegation(chain);
  return runOnce(client, session, {
    ...command,
    command: "ack",
    workId: chain.root_obligation_id,
    etaAt: undefined,
    keyAs: command,
  });
}
