// Optional integration: Academy as a directory of named agents. Core reaches it
// only through these entries; without the `academy` command every entry reports
// "unavailable" and core carries on.
//   listAcademyAgents / academyAgentAt: which agent lives in a folder, from
//     `academy list --slack-rows` on the caller's PATH. The match is on the rows'
//     cwd, never a path pattern: an agent id can differ from its name.
//   lookupAcademyAgent: resolves `academy:<name>` with `academy list --agent-row`.
//   homeFileReader: an agent's home and the runtime its agent.yaml names, with no process start.

import { execFile, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { homedir } from "node:os";
import { promisify } from "node:util";

import { AgentCommandError } from "../cli/agent_commands.mjs";
import { tightbeamRecipeCommand } from "../cli/package_context.mjs";

// Copied from Academy's agent-name rule.
export const ACADEMY_NAME_RE = /^[a-z][a-z0-9-]{0,31}$/;

function debugLog(fields) {
  if (!process.env.TIGHTBEAM_HOOK_DEBUG) return;
  try {
    process.stderr.write(
      `${JSON.stringify({ component: "tightbeam-agent", ...fields })}\n`,
    );
  } catch {
    // Diagnostics never change the result.
  }
}

/**
 * Every Owner and Principal Academy knows, as `{name, cwd}`. null when the rows
 * cannot be read (no academy command, a failure, or an answer that is not a list).
 * shortcut: Curators are not in these rows, so their homes read as plain folders.
 * @returns {Array<{name: string, cwd: string}>|null}
 */
export function listAcademyAgents({ log = debugLog } = {}) {
  const ran = spawnSync("academy", ["list", "--slack-rows"], {
    encoding: "utf8",
    env: process.env,
    timeout: 15_000,
  });
  let rows = null;
  try {
    rows = ran.status === 0 ? JSON.parse(ran.stdout.trim()) : null;
  } catch {
    // Falls through to unreadable.
  }
  const agents = Array.isArray(rows)
    ? rows
        .filter(
          (row) =>
            typeof row?.name === "string" &&
            typeof row.cwd === "string" &&
            path.isAbsolute(row.cwd),
        )
        .map(({ name, cwd }) => ({ name, cwd }))
    : null;
  log({
    event: "agent_academy.list",
    params: {},
    result: {
      status: ran.status,
      error: ran.error?.code ?? null,
      agents: agents?.length ?? null,
    },
    status: agents ? "ok" : "unavailable",
  });
  return agents;
}

const canonicalFolder = (folder) => {
  try {
    return fs.realpathSync(folder);
  } catch {
    return path.resolve(folder);
  }
};

// Legacy Slack mappings predate a distinction between standalone and
// managed launches. Recognize Academy's ownership marker and roster root,
// including unmarked homes created before the marker was introduced.
export function isAcademyHome(cwd, env = process.env) {
  return (
    fs.existsSync(path.join(cwd, ".academy-agent.json")) ||
    path.dirname(canonicalFolder(cwd)) === canonicalFolder(rosterRoot(env))
  );
}

/**
 * The Academy agent whose home is `cwd`. null: no agent lives there; undefined:
 * the rows could not be read, so the folder cannot be told from any other.
 * @returns {string|null|undefined}
 */
export function academyAgentAt(cwd) {
  if (typeof cwd !== "string" || cwd.length === 0) return null;
  const agents = listAcademyAgents();
  if (agents === null) return undefined;
  const here = canonicalFolder(cwd);
  return (
    agents.find((agent) => canonicalFolder(agent.cwd) === here)?.name ?? null
  );
}

// Academy's agent.yaml spellings and the tokens its agent row answers with.
const RUNTIME_BY_YAML = new Map([
  ["claude_code", "claude-code"],
  ["codex", "codex"],
  ["copilot", "copilot"],
  ["pi", "pi"],
]);

// The last top-level `key:` line wins, unquoted: the value Academy's own reader takes.
const yamlScalar = (text, key) =>
  text
    .split(/\r?\n/)
    .findLast((line) => line.startsWith(`${key}:`))
    ?.slice(key.length + 1)
    .trim()
    .replace(/^["']|["']$/g, "");

const homeYaml = (dir) => {
  try {
    return fs.readFileSync(path.join(dir, "agent.yaml"), "utf8");
  } catch {
    return ""; // Unreadable: Academy is asked, and its failure is the one logged.
  }
};

/**
 * Whether a session of `name` in `cwd` sits in what claims to be its own home, so that folder must still be the home. A repo,
 * or a home whose agent.yaml names another agent, is only where the session works. The marker file is not asked: it keeps the
 * folder's first name after a rename.
 */
export const claimsHome = (name, cwd, env = process.env) =>
  isAcademyHome(cwd, env) &&
  (yamlScalar(homeYaml(cwd), "name") || name) === name;

const rosterRoot = (env) =>
  env.AGENTS_ROOT || path.join(env.HOME || homedir(), ".academy", "agents");

// Every home in the roster by Academy's own rule: a real folder (no link) with an agent-name spelling, so a backup or a
// deleted home never counts. The folder can differ from the agent's name.
function rosterHomes(root) {
  let entries = [];
  try {
    entries = fs.readdirSync(root, { withFileTypes: true });
  } catch {
    // No roster: Academy is asked, and its failure is the one logged.
  }
  return entries
    .filter((entry) => entry.isDirectory() && ACADEMY_NAME_RE.test(entry.name))
    .map((entry) => path.join(root, entry.name))
    .map((dir) => ({ dir, text: homeYaml(dir) }));
}

/**
 * A reader of the home and runtime agent.yaml gives an agent, for a session in `cwd`: null when only Academy can say (no
 * file, another name, two homes with the name, or no runtime it lists). A folder that claims to be the agent's home answers
 * alone; for any other the roster is searched, read at most once per reader. Make a new reader for each tick, so a switch
 * shows at once.
 * It is the whole of Academy's answer today; if Academy ever picks a runtime from anything else, this must go.
 * @returns {(name: string, cwd: string) => {cwd: string, runtime: string}|null}
 */
export function homeFileReader(env = process.env) {
  const root = rosterRoot(env);
  let roster = null;
  const candidates = (name, cwd) => {
    if (!claimsHome(name, cwd, env)) return (roster ??= rosterHomes(root));
    const inRoster =
      path.dirname(canonicalFolder(cwd)) === canonicalFolder(root);
    return inRoster ? [{ dir: cwd, text: homeYaml(cwd) }] : [];
  };
  return (name, cwd) => {
    const homes = candidates(name, cwd).filter(
      // Academy's rule: a home with no name of its own goes by its folder.
      ({ dir, text }) =>
        (yamlScalar(text, "name") || path.basename(dir)) === name,
    );
    if (homes.length !== 1) return null;
    const runtime = RUNTIME_BY_YAML.get(yamlScalar(homes[0].text, "runtime"));
    return runtime ? { cwd: homes[0].dir, runtime } : null;
  };
}

function usableAcademyRow(row, name) {
  if (row?.name !== name) return false;
  if (typeof row.cwd !== "string" || !path.isAbsolute(row.cwd)) return false;
  return typeof row.runtime === "string" && typeof row.draft === "boolean";
}

// `definitive`: the directory gave a usable answer that no retry changes (a draft, a moved home). Everything else
// (a crash, a odd exit, garbage stdout) may be transient; the daemon defers those instead of ending the wake.
function academyRefusal(message, { definitive = false } = {}) {
  const error = new AgentCommandError("usage_error", message, {
    next_action: `${tightbeamRecipeCommand()} agent --help`,
  });
  error.definitive = definitive;
  return error;
}

/**
 * Looks up `academy:<name>` with `academy list --agent-row <name>` on the
 * caller's PATH, before any write. The row is untrusted input: it is checked
 * before its cwd or runtime reach a registration.
 * @returns {{cwd: string, runtime: string}}
 */
export function lookupAcademyAgent(name, { log = debugLog } = {}) {
  const ran = spawnSync("academy", ["list", "--agent-row", name], {
    encoding: "utf8",
    env: process.env,
    timeout: 15_000,
  });
  return checkedAgentRow(name, ran, log);
}

const runDirectory = promisify(execFile);

// The daemon must keep servicing other lanes during directory lookups.
// A name alone cannot authorize redirecting a configured channel to a new home.
export async function lookupAcademyAgentAt(
  name,
  cwd,
  { env = process.env, signal, log = debugLog } = {},
) {
  if (!ACADEMY_NAME_RE.test(name))
    throw academyRefusal("Invalid Academy name", { definitive: true });
  const ran = await runDirectory("academy", ["list", "--agent-row", name], {
    encoding: "utf8",
    env,
    timeout: 15_000,
    signal,
  }).then(
    ({ stdout }) => ({ status: 0, stdout }),
    (error) =>
      Number.isInteger(error.code)
        ? { status: error.code }
        : { status: null, error },
  );
  // A spawn failure or timeout is not a refusal from the directory.
  if (ran.error) throw ran.error;
  const row = checkedAgentRow(name, ran, log);
  // A null cwd asks by name alone: the caller holds no folder that claims to be the home (a Helm job, a session in a repo).
  if (
    cwd !== null &&
    fs.realpathSync.native(row.cwd) !== fs.realpathSync.native(cwd)
  )
    throw academyRefusal("Academy home changed", { definitive: true });
  return row;
}

function checkedAgentRow(name, ran, log) {
  log({
    event: "agent_academy.lookup",
    params: { name },
    result: { status: ran.status, error: ran.error?.code ?? null },
    status: ran.status === 0 ? "ok" : "refused",
  });
  if (ran.error?.code === "ENOENT")
    throw academyRefusal(
      `academy:${name} needs the academy command on PATH; it was not found`,
    );
  if (ran.error)
    throw academyRefusal(
      `academy list --agent-row ${name} failed: ${ran.error.message}`,
    );
  if (ran.status === 1) throw academyRefusal(`unknown Academy agent ${name}`);
  let row = null;
  try {
    row = ran.status === 0 ? JSON.parse(ran.stdout.trim()) : null;
  } catch {
    // Falls through to the malformed-row refusal.
  }
  if (!usableAcademyRow(row, name))
    throw academyRefusal(
      `academy list --agent-row ${name} returned an unusable answer (exit ${ran.status})`,
    );
  // academy run refuses a draft Owner, so no session could ever take the message.
  if (row.draft)
    throw academyRefusal(
      `Academy agent ${name} has no signed mandate; run academy start ${name}`,
      { definitive: true },
    );
  return { cwd: row.cwd, runtime: row.runtime };
}
