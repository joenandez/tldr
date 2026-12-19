// tldr-7 `recovery limit-ended`: the command a person runs to reopen a session by hand, and the owner facts it
// depends on. Shared by the survey (an interactive session it lists) and the observation (a note nobody took).
// No `ps` and no spawn: the owner is the one the daemon recorded.

import os from "node:os";
import path from "node:path";

import { LEGACY_RUNTIME_ALIASES } from "../../runtimes/builtins.mjs";

const canonicalRuntime = (runtime) =>
  LEGACY_RUNTIME_ALIASES[runtime] ?? runtime;

// An endpoint that is no longer the holder: closed, or superseded by a replacement. One definition for the survey
// and the observation (the endpoint table is aliased `e`); both also select who replaced it.
export const REPLACED_SQL = `(e.state = 'closed' OR EXISTS (SELECT 1 FROM resume_requests s WHERE s.endpoint_id = e.id AND s.replacement_endpoint_id IS NOT NULL))`;
export const REPLACEMENT_SQL = `(SELECT s.replacement_endpoint_id FROM resume_requests s WHERE s.endpoint_id = e.id AND s.replacement_endpoint_id IS NOT NULL ORDER BY s.created_at DESC LIMIT 1)`;
// A resume launch is in flight: a pending or claimed request.
export const IN_FLIGHT_SQL = `EXISTS (SELECT 1 FROM resume_requests q WHERE q.endpoint_id = e.id AND q.state IN ('pending', 'claimed'))`;

// The owner of an endpoint as recorded (no `ps`): a recorded pid with no exit stamp is taken as alive.
export const ownerOf = (row) => ({
  recorded: (row.owner_process_pid ?? null) !== null,
  pid: row.owner_process_pid ?? null,
  exited_at: row.owner_process_exited_at ?? null,
  launch_token: (row.owner_launch_token ?? null) !== null,
  start_identity: row.owner_process_start_identity ?? null,
});
const ownerIsAlive = (owner) => owner.recorded && owner.exited_at === null;

// The human command that reopens a session where its user works: runtime data only, never a product name.
const shq = (text) => `'${String(text).replace(/'/gu, "'\\''")}'`;
const RESUME_COMMAND = {
  "claude-code": "claude --resume",
  codex: "codex resume",
};
// A pid is not a session: on a shared machine it may have been reused. The user stops the owner only if the pid
// is still the process recorded (same runtime, same start time); with no start recorded, no pid is named.
function stopFirst(endpoint, owner) {
  const runtime =
    RESUME_COMMAND[canonicalRuntime(endpoint.runtime)].split(" ")[0];
  return owner.start_identity
    ? `if pid ${owner.pid} is still ${runtime} started ${owner.start_identity}, stop it first, then: `
    : "stop the session's live process first, then: ";
}
// The env the provider reads its config dir from, when it is not the default: a session that lives under another
// config dir is not found by a bare `claude --resume`.
const CONFIG_ENV = {
  "claude-code": ["CLAUDE_CONFIG_DIR", ".claude"],
  codex: ["CODEX_HOME", ".codex"],
};
export function configEnv(runtime, { env = process.env, home = os.homedir() }) {
  const [name, dir] = CONFIG_ENV[canonicalRuntime(runtime)] ?? [];
  const value = env?.[name];
  return value && path.resolve(value) !== path.join(home, dir)
    ? `${name}=${shq(path.resolve(value))} `
    : "";
}

// The command that reopens a session, or null: for an id that would read as an option, and for an endpoint that
// is replaced or has a resume launch in flight (a second process on it is the failure; `endpoint.replaced` and
// `endpoint.in_flight` come from the SQL above). With the owner alive, or never recorded, the user stops it first.
export function resumeCommand(endpoint, owner) {
  const command = RESUME_COMMAND[canonicalRuntime(endpoint.runtime)];
  const id = endpoint.provider_session_id;
  if (!command || !id || id.startsWith("-")) return null;
  if (endpoint.replaced || endpoint.in_flight) return null;
  const cd = endpoint.authority_reference
    ? `cd -- ${shq(endpoint.authority_reference)} && `
    : "";
  const resume = `${cd}${endpoint.config_env ?? ""}${command} ${/^[A-Za-z0-9._-]+$/u.test(id) ? id : shq(id)}`;
  // No recorded owner is no proof of none: an interactive session's TUI is likely still open on it.
  return ownerIsAlive(owner) || !owner.recorded
    ? `${stopFirst(endpoint, owner)}${resume}`
    : resume;
}
