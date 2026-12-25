// `agent reply` on a user request with work still out with a delegate: delegate --to, or
// a request opened with --parent-work. The reply cannot be the result: before the ack it is the ack,
// after it it is refused with the verbs that keep the request open. The delegate's report wakes the
// holder to send the result.
import { AgentCommandError } from "./agent_commands.mjs";

const ackOwed = (chain) =>
  Boolean(chain.ack_due_at) &&
  !chain.ack_accepted_at &&
  Boolean(chain.ack_message_id);
// An ack already on its way to the user is not sent again (521.14).
export const ackPending = (chain) =>
  chain.status !== "done" && !chain.ack_in_flight && ackOwed(chain);

/**
 * Whether this session acts on the chain as a delegate: it reports to the session that delegated the
 * work and owes the user nothing. Holding the request itself too, only naming the delegation counts.
 */
export function holdsAsDelegate(chain, session, workId) {
  const mine = (node) =>
    node.status === "open" &&
    node.custodian_endpoint_id === session.endpoint_id;
  const holdsRequest = (chain.attempts ?? []).some(mine);
  return (chain.delegations ?? []).some(
    (node) => mine(node) && (!holdsRequest || node.obligation_id === workId),
  );
}

export const owesUserAck = (chain, session, workId) =>
  ackPending(chain) && !holdsAsDelegate(chain, session, workId);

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

/** A delegate's reply run as its report; the reply run as the ack when child work is open and the ack is owed; else null. */
export async function replyOverOpenChildWork(
  { runOnce, client, session },
  command,
  chain,
) {
  if (holdsAsDelegate(chain, session, chain.root_obligation_id))
    return runOnce(client, session, {
      ...command,
      command: "update",
      workId: chain.root_obligation_id,
      keyAs: command,
    });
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
