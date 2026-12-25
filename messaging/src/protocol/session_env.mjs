// One session's identity in the environment, which a long-lived process
// must not pass on. The daemon is started by whichever client reaches it
// first, often a Helm run or a Subspace or Claude Code session; without this
// every session it later wakes would run as that one session: its Helm job
// and report duty, its Subspace topic, its Claude Code wiring.
// Shared by ensureDaemon (src/cli/bootstrap.mjs) and the resumer's child env.
//
// The runtime session ids: the child's runtime stamps its own, and an
// inherited one is the confusion src/cli/hook_identity.mjs documents.
// The session-host binding (TIGHTBEAM_HOST, TIGHTBEAM_HOST_REF): a headless
// resume is not in any host's pane, and the child's SessionStart would
// otherwise register the daemon's own binding. The launch token and
// placeholder name one launch; the resumer sets fresh ones. The Academy identity: a
// genuine Academy resume goes through `academy run`, which sets it itself; that
// includes BACKSTORY_AGENT, which Backstory stamps on each captured turn.
// The Academy run flags (owner heartbeat, nightly) and BEADS_ACTOR name one run too: a leaked
// ACADEMY_OWNER_RUN=heartbeat made woken Principals skip their work and exit 0.
//
// Claude Code names are exact because CLAUDE_CODE_* also holds user
// configuration; HELM_, GROVE_ and SUBSPACE_AGENT_ are per-launch only.
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

import { agentHome, defaultStateRoot, legacyStateRoot } from './state_root_location.mjs';

const SESSION_ENV_NAMES = new Set([
  'CLAUDE_SESSION_ID', 'CLAUDE_CODE_SESSION_ID', 'CODEX_THREAD_ID',
  'TIGHTBEAM_HOST', 'TIGHTBEAM_HOST_REF', 'TIGHTBEAM_LAUNCH_TOKEN', 'TIGHTBEAM_PLACEHOLDER_ENDPOINT_ID',
  'ACADEMY_AGENT_NAME', 'ACADEMY_AGENT_DIR', 'ACADEMY_PROJECT_DIR', 'BACKSTORY_AGENT',
  'ACADEMY_OWNER_RUN', 'ACADEMY_STOPPED_ITEMS', 'ACADEMY_STEP_BACK', 'ACADEMY_INITIATIVE_ACTIONS',
  'ACADEMY_NIGHTLY_JOB', 'ACADEMY_NIGHTLY_RUN', 'BEADS_ACTOR',
  'CLAUDECODE', 'CLAUDE_CODE_ENTRYPOINT', 'CLAUDE_CODE_CHILD_SESSION', 'CLAUDE_CODE_SESSION_ATTENDED',
  'CLAUDE_CODE_MESSAGING_SOCKET', 'CLAUDE_CODE_MESSAGING_TOKEN', 'CLAUDE_NONINTERACTIVE', 'CLAUDE_PID',
  'CLAUDE_PROJECT_DIR', 'CLAUDE_ENV_FILE', 'CLAUDE_PLUGIN_ROOT', 'CLAUDE_PLUGIN_DATA',
]);
const SESSION_ENV_PREFIXES = ['HELM_', 'GROVE_', 'SUBSPACE_AGENT_'];

export function withoutSessionEnv(env) {
  return Object.fromEntries(Object.entries(env).filter(([name]) =>
    !SESSION_ENV_NAMES.has(name) && !SESSION_ENV_PREFIXES.some((prefix) => name.startsWith(prefix))));
}

// The one PATH every long-lived daemon and every run it spawns gets, whoever started it.
// The starter's PATH is not used at all: nested `npm run` prefixes put a dev worktree's
// node_modules/.bin first (a shadow bd, wrong tools), and a trimmed one lost /opt/homebrew/bin.
// Order: the daemon's own node runtime; the user bins Subspace and installers use (~/.subspace/bin
// holds the claude/codex wrappers Subspace sessions run); Homebrew; macOS path_helper's /etc/paths and
// /etc/paths.d (files in name order); the system bins; user tool managers. Only dirs that exist
// (Linux/WSL have no /etc/paths or /opt/homebrew). Home is the account's, not $HOME, so a test world's
// HOME never shapes the real daemon's PATH. No shell runs. Read once per home: each woken run asks.
const ALLOWLIST = (home) => [path.join(home, '.subspace', 'bin'), path.join(home, '.local', 'bin'),
  '/opt/homebrew/bin', '/opt/homebrew/sbin'];
const SYSTEM_BINS = ['/usr/local/bin', '/usr/local/sbin', '/home/linuxbrew/.linuxbrew/bin', '/usr/bin', '/bin',
  '/usr/sbin', '/sbin'];
const TOOL_BINS = (home) => ['.cargo/bin', '.bun/bin', '.pyenv/shims', 'go/bin'].map((dir) => path.join(home, dir));
const pathByHome = new Map();

export function accountHome() {
  try { return os.userInfo().homedir || os.homedir(); } catch { return os.homedir(); }
}

/** The daemon PATH as a string. `io` (home, runtimeBin, readFile, readDir, exists) is for tests. */
export function daemonPath(io) {
  if (io) return readDaemonPath(io).join(':');
  return pinnedPath(process.env, process.env.TIGHTBEAM_STATE_ROOT) ?? loginPath();
}

function loginPath() {
  const home = accountHome();
  if (!pathByHome.has(home)) pathByHome.set(home, readDaemonPath({ home }).join(':'));
  return pathByHome.get(home);
}

// The live daemon's root (and the pre-umbrella one); no root named means the real one.
export function isRealStateRoot(stateRoot) {
  if (!stateRoot) return true;
  const home = accountHome();
  // Canonical paths: a symlink or case alias of the real root is the real root.
  return [defaultStateRoot(home), legacyStateRoot(home)].map(canonicalPath).includes(canonicalPath(stateRoot));
}

function canonicalPath(dir) {
  try { return fs.realpathSync.native(dir); } catch { return path.resolve(dir); }
}

// TIGHTBEAM_DAEMON_PATH: a test world pins its stub runtimes with it, so a woken run never starts the
// host's real claude or codex. Honored for a test root only: the real root's daemon never reads it.
function pinnedPath(env, stateRoot) {
  return env.TIGHTBEAM_DAEMON_PATH && !isRealStateRoot(stateRoot) ? env.TIGHTBEAM_DAEMON_PATH : null;
}

// npm run-script's env describes the starter's `npm run`, not the daemon: the launchd job carried 21
// npm_* vars from an install.
const fromNpmRun = (name) => /^npm_/i.test(name) || name === 'INIT_CWD';

// The real daemon's env is this allowlist, never the starter's whole env: a deny list
// missed names twice, and an install from an agent shell put its run flags, pane ids, host gate,
// provider routing and user API keys into the launchd plist and every woken run. Only account,
// locale, network and tool-home configuration passes; PATH is rebuilt below.
const DAEMON_ENV_NAMES = new Set([
  'HOME', 'USER', 'LOGNAME', 'SHELL', 'LANG', 'TZ', 'TMPDIR',
  'SSH_AUTH_SOCK', 'XDG_RUNTIME_DIR', 'DBUS_SESSION_BUS_ADDRESS', 'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'XDG_CACHE_HOME',
  'XDG_STATE_HOME', 'GIT_CONFIG_GLOBAL', 'GIT_SSH_COMMAND',
  'BEADS_DIR', 'ACADEMY_ROOT', 'ACADEMY_HOME', 'CODEX_HOME', 'CLAUDE_CONFIG_DIR', 'SUBSPACE_HOME', 'TLDR_AGENT_HOME',
  'HTTP_PROXY', 'HTTPS_PROXY', 'NO_PROXY', 'ALL_PROXY', 'http_proxy', 'https_proxy', 'no_proxy', 'all_proxy',
  'NODE_EXTRA_CA_CERTS',
  'TIGHTBEAM_STATE_ROOT', 'TIGHTBEAM_LOG_LEVEL', 'TIGHTBEAM_RESUME_LEASE_MS', 'TIGHTBEAM_RESUME_STALE_AFTER_DAYS',
  'TIGHTBEAM_TACHYON_REPLY_DIAGNOSTICS', 'TIGHTBEAM_BOOTSTRAP_DEBUG', 'TIGHTBEAM_HOOK_DEBUG', 'TIGHTBEAM_HOOK_DEBUG_FILE',
]);
const daemonAllows = (name) => DAEMON_ENV_NAMES.has(name) || name.startsWith('LC_');

/**
 * The env of a long-lived daemon serving `stateRoot`, and of every run it wakes: for the real root
 * only allowlisted names; for a test root, nothing from the starter's npm run and its
 * TIGHTBEAM_DAEMON_PATH. Always the daemon PATH.
 */
export function daemonEnv(env, stateRoot) {
  const real = isRealStateRoot(stateRoot);
  // shortcut: a test root keeps its starter's env, because test worlds hand their daemon stub and
  // gate settings by env; allowlist it too if a non-default root ever serves real sessions.
  const clean = Object.fromEntries(Object.entries(env).filter(([name]) => (real ? daemonAllows(name) : !fromNpmRun(name))));
  clean.PATH = pinnedPath(clean, stateRoot) ?? loginPath();
  return clean;
}

function readDaemonPath({ home = accountHome(), runtimeBin = path.dirname(process.execPath),
  readFile = (file) => fs.readFileSync(file, 'utf8'), readDir = (dir) => fs.readdirSync(dir), exists = fs.existsSync }) {
  const lines = (file) => { try { return readFile(file).split('\n').map((line) => line.trim()).filter(Boolean); } catch { return []; } };
  let parts = [];
  try { parts = readDir('/etc/paths.d').sort(); } catch { /* not macOS */ }
  const login = [...lines('/etc/paths'), ...parts.flatMap((name) => lines(path.join('/etc/paths.d', name)))];
  return [...new Set([runtimeBin, ...ALLOWLIST(home), ...login, ...SYSTEM_BINS, ...TOOL_BINS(home)])]
    .filter((dir) => dir && exists(dir));
}

// The operator's env file for woken runs: the systemd units load it (EnvironmentFile in
// scheduling/src/lib/systemd_units.mjs) and the allowlist above then dropped it, so a host whose runtime
// authenticates by env (API key, gateway, Bedrock, Vertex) never answered a wake. Read here so every
// platform and runtime gets it from one place; never put in a launchd job file. A test root reads only
// the file TIGHTBEAM_DAEMON_ENV_FILE names, never the account's.
export function operatorEnvFile(env, stateRoot) {
  if (!isRealStateRoot(stateRoot)) return env.TIGHTBEAM_DAEMON_ENV_FILE || null;
  return path.join(accountHome(), '.config', 'tldr-agents', 'daemon.env');
}

// systemd EnvironmentFile lines (LF or CRLF): NAME = value, # comments, single quotes literal, double
// quotes with \" \\ \$ escapes. PATH stays the daemon PATH; session identity and the principal never pass.
const OPERATOR_DROPPED = new Set(['PATH', 'TIGHTBEAM_PRINCIPAL_REF']);
const ENV_LINE = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/;
const unquote = (raw) => {
  const quoted = /^(["'])(.*)\1$/.exec(raw);
  if (!quoted) return raw;
  return quoted[1] === "'" ? quoted[2] : quoted[2].replace(/\\(["\\$`])/g, '$1');
};

export function operatorEnv(file) {
  const pairs = readOperatorFile(file).split(/\r?\n|\r/).map((line) => ENV_LINE.exec(line)).filter(Boolean)
    .map(([, name, raw]) => [name, unquote(raw)]);
  return withoutSessionEnv(Object.fromEntries(pairs.filter(([name]) => !OPERATOR_DROPPED.has(name))));
}

// A missing file adds nothing; any other read error is reported (path and code only) so a wake that
// then fails auth has a cause in the daemon log.
function readOperatorFile(file) {
  try {
    return file ? fs.readFileSync(file, 'utf8') : '';
  } catch (error) {
    if (error.code !== 'ENOENT') {
      process.stderr.write(`${JSON.stringify({ event: 'operator_env_unreadable', status: 'warn', params: { file, code: error.code } })}\n`);
    }
    return '';
  }
}

/** A woken run's base env (resumer childEnv, every runtime): the daemon env plus the operator's daemon.env. */
export function wokenRunEnv(env, stateRoot) {
  return { ...daemonEnv(withoutSessionEnv(env), stateRoot), ...operatorEnv(operatorEnvFile(env, stateRoot)) };
}

/** The env ensureDaemon starts the `stateRoot` daemon with: no session identity, then daemonEnv. */
export function daemonStartEnv(env, stateRoot) {
  return daemonEnv(withoutSessionEnv(env), stateRoot);
}

// Slack is for Academy agents only (tldr, 2026-10-26): a session with no
// Academy agent name neither sees nor selects the slack route.
export const routeOpenTo = (selector, academyAgentName) => selector !== 'slack' || Boolean(academyAgentName);

// The same slug as agentChannelKey in src/lib/slack_owner_channel.mjs, the source of truth.
export const slackAgentKey = (name) => String(name ?? '').toLowerCase().replace(/[^a-z0-9_-]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 80);

// Slack is opt-in: only `tldr-agents slack channels add` gives an agent a channel row, and only that
// agent gets a Slack copy or is offered the route. Read straight from the map (messaging imports nothing
// from src/lib); no file, no table, or an unreadable map all mean "not added".
export function slackChannelAdded(name) {
  const key = slackAgentKey(name);
  const file = path.join(agentHome(), 'slack-channel-map.sqlite');
  if (!key || !fs.existsSync(file)) return false;
  let db;
  try {
    db = new DatabaseSync(file, { readOnly: true, timeout: 5000 });
    return Boolean(db.prepare('SELECT 1 FROM agent_channel WHERE agent_name = ?').get(key));
  } catch (error) {
    if (!/no such table/.test(String(error?.message))) {
      process.stderr.write(`${JSON.stringify({ ts: new Date().toISOString(), event: 'slack_channel_lookup_failed', status: 'warn', params: { agent: name }, result: { message: String(error?.message ?? error) } })}\n`);
    }
    return false;
  } finally {
    db?.close();
  }
}
