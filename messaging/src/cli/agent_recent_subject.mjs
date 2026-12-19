// ac-jfv.332 (3): a result sent as a new message to the user opens a second thread for one request.
// `send --to user` under the subject of a user request this session's lineage closed in the last
// 24 h is refused, naming the command that posts in that request's thread. Refuse, never reroute:
// the agent sees where the message goes. Exact match after trim, lowercase, collapsed spaces and
// leading "Re:" prefixes, so an unrelated subject is never caught.
import { AgentCommandError } from "./agent_commands.mjs";
import { conversationUserChain, isClosedChain } from "./agent_reply_flow.mjs";
import { tightbeamRecipeCommand } from "./package_context.mjs";

// Diagnostics go to stderr only under TIGHTBEAM_HOOK_DEBUG, like the other agent CLI logs.
function debugLog(fields) {
  if (!process.env.TIGHTBEAM_HOOK_DEBUG) return;
  process.stderr.write(
    `${JSON.stringify({ component: "tightbeam-agent", ...fields })}\n`,
  );
}

const WINDOW_MS = 24 * 60 * 60 * 1000;
const LIST_LIMIT = 200;

export const normalizedSubject = (subject) =>
  String(subject ?? "")
    .trim()
    .toLowerCase()
    .replace(/\s+/g, " ")
    .replace(/^(re:\s*)+/, "");

/** Throws when `command.subject` names a user request this session closed within 24 h. */
export async function refuseClosedRequestSubject(
  { client, session, now = Date.now() },
  command,
) {
  const wanted = normalizedSubject(command.subject);
  if (!wanted) return;
  let candidates;
  let chains;
  try {
    const listed = await client.request("thread.list", {
      principal_id: session.principal_id,
      endpoint_id: session.endpoint_id,
      process_generation: session.process_generation,
      all: true,
      limit: LIST_LIMIT,
    });
    candidates = (listed?.threads ?? []).filter(
      (thread) =>
        !thread.open &&
        normalizedSubject(thread.subject) === wanted &&
        now - Date.parse(thread.last_activity_at) < WINDOW_MS,
    );
    chains = await Promise.all(
      candidates.map((thread) =>
        conversationUserChain(client, thread.conversation_id),
      ),
    );
  } catch (error) {
    // Advisory, like the parent-work preflight: a daemon without the reads, or a failed one, sends.
    debugLog({
      event: "send.closed_subject_check",
      result: { code: error?.code ?? "error", message: error?.message },
      status: "unchecked",
    });
    return;
  }
  const index = chains.findIndex(({ user }) => user && isClosedChain(user));
  if (index === -1) return;
  const thread = candidates[index];
  const next = `${tightbeamRecipeCommand()} agent send --thread ${thread.conversation_id} --body "<message>"`;
  throw new AgentCommandError(
    "closed_request_thread",
    `"${thread.subject}" is a user request you closed in the last 24 h; post in its thread instead of starting a new one: ${next}`,
    { details: { thread_id: thread.conversation_id }, next_action: next },
  );
}
