// Optional integration: launching and waking a named agent through Academy.
// Core reaches it only through runtimes/launch_seam.mjs.
//   launchWrapper: an endpoint that carries an agent name is started with
//     `academy run <name> --runtime-once <runtime> -- <runtime args>`.
//     --runtime-once pins the session's own provider without persisting it;
//     --agent would rewrite the agent's config and re-register its scheduled jobs.
//   wakeVehicle: the only way a Copilot endpoint is woken, `academy run ... --managed-resume-stdin`.

export const ACADEMY_LAUNCH = Object.freeze({
  launchWrapper({ record, agentName, args }) {
    return {
      command: "academy",
      args: ["run", agentName, "--runtime-once", record.id, "--", ...args],
    };
  },
  wakeVehicle: Object.freeze({
    canWake,
    buildResume: buildCopilotWakeInvocation,
    buildSpawn: buildCopilotSpawnInvocation,
  }),
});

// The argv suffix per STORED mode. Only approve-all can run the exact
// `agent receive` the brief names (acpx denies the execute request under
// the other modes), so only it has an entry; an absent key is a refusal,
// never a fallback.
const WAKE_PERMISSION_ARGS = Object.freeze({
  "approve-all": Object.freeze(["--permission-mode", "approve-all"]),
});

function canWake(mode) {
  return Object.hasOwn(WAKE_PERMISSION_ARGS, mode);
}

/**
 * The Academy-managed resume argv. Every element is a literal except the
 * three validated slots (agent name, session UUID, bodyless brief); the
 * caller checks them first, and this refuses a mode with no entry. `briefFile`
 * is the full brief with the message body, or null: the caller writes it to a
 * private file and names it to Academy in ACADEMY_PROMPT_FILE (tldr-42:
 * a body never rides argv). Version skew: an old Academy ignores that env and
 * shows the bodyless `-p` brief; an old tldr sets none and a new Academy uses `-p`.
 * `--runtime-once`, not `--agent`: Academy persists an `--agent` choice and
 * re-registers the agent's jobs, so a wake of an old Copilot session would
 * undo a later switch to another runtime.
 */
function buildCopilotWakeInvocation({
  agentName,
  sessionId,
  mode,
  prompt,
  briefFile = null,
}) {
  if (!canWake(mode)) return null;
  return {
    form: "resume",
    command: "academy",
    args: [
      "run",
      agentName,
      "--runtime-once",
      "copilot",
      "--",
      "--managed-resume-stdin",
      "--resume",
      sessionId,
      ...WAKE_PERMISSION_ARGS[mode],
      "-p",
      prompt,
    ],
    prompt: null,
    briefFile,
    debugFile: null,
  };
}

/** The sessionless named spawn: the resume argv without a session to resume. */
function buildCopilotSpawnInvocation({ agentName, prompt, briefFile = null }) {
  return {
    form: "spawn",
    command: "academy",
    args: [
      "run",
      agentName,
      "--runtime-once",
      "copilot",
      "--",
      ...WAKE_PERMISSION_ARGS["approve-all"],
      "-p",
      prompt,
    ],
    prompt: null,
    briefFile,
    debugFile: null,
  };
}
