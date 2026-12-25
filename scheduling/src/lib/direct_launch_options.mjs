// The options a direct agent process run launched with, read from its argv, for the resume binding its
// confirmed identity is stamped with. A per-runtime allowlist: every flag listed either maps to an option a wake can
// render or is known not to change how a wake behaves. Anything else (an unknown flag, a config override, a profile,
// a resumed session, a value that does not parse, a flag given twice) gives null, and the row carries no binding.

import {
  FULL_ACCESS_MODES,
  PROVIDER_SPECS,
} from "./runtime_option_catalog.mjs";
import {
  RESUME_RUNTIMES,
  resumeRuntimeName,
} from "./scheduled_resume_runtimes.mjs";

const NOOP = [false, () => true];
// A flag that may be given once: it records `value` under `key`.
const once = (key, check = () => true) => [
  true,
  (st, value) => {
    if (value === undefined || st[key] !== undefined || !check(value)) {
      return false;
    }
    st[key] = value;
    return true;
  },
];
const flag = (key, value) => [
  false,
  (st) => {
    if (st[key] !== undefined) return false;
    st[key] = value;
    return true;
  },
];

const valid = (runtime, field) => (value) =>
  RESUME_RUNTIMES[runtime].options[field].valid(value);

// A claude permission mode a wake could be asked to match: bypassPermissions is the full-access one; any other must be
// a claude mode that is not a full-access spelling (the catalog's `yolo` is Helm's alias, not a claude value).
const claudeMode = (value) =>
  value === "bypassPermissions" ||
  (PROVIDER_SPECS.claude.permission_mode.values.includes(value) &&
    !FULL_ACCESS_MODES.includes(value));

const oneOf = (values) => (value) => values.includes(value);
const names = (list, rule) =>
  Object.fromEntries(list.map((name) => [name, rule]));
const APPROVALS = ["untrusted", "on-failure", "on-request", "never"];
const SANDBOXES = ["read-only", "workspace-write", "danger-full-access"];

const CODEX_SUBCOMMANDS = ["resume", "fork", "review", "help"];

const SPECS = Object.freeze({
  "claude-code": {
    flags: {
      "-p": NOOP,
      "--print": NOOP,
      "--verbose": NOOP,
      "--output-format": once("format", oneOf(["stream-json"])),
      "--dangerously-skip-permissions": flag("permission", "bypassPermissions"),
      "--permission-mode": once("permission", claudeMode),
      "--model": once("model", valid("claude-code", "model")),
      "--effort": once("effort", valid("claude-code", "reasoning_effort")),
    },
    // At most the prompt; no permission flag is no claimed permission.
    permission: (st, positional) =>
      positional.length <= 1 ? (st.permission ?? null) : undefined,
  },
  codex: {
    flags: {
      "--json": NOOP,
      "--skip-git-repo-check": NOOP,
      "--dangerously-bypass-approvals-and-sandbox": flag("bypass", true),
      ...names(
        ["-a", "--ask-for-approval"],
        once("approval", oneOf(APPROVALS)),
      ),
      ...names(["-s", "--sandbox"], once("sandbox", oneOf(SANDBOXES))),
      ...names(["-m", "--model"], once("model", valid("codex", "model"))),
    },
    // `exec` then at most the prompt; full access is the bypass flag (it subsumes -a and -s), or never + danger-full-access.
    permission: (st, [command, prompt, ...rest]) => {
      if (!["exec", "e"].includes(command) || rest.length > 0) return undefined;
      if (CODEX_SUBCOMMANDS.includes(prompt)) return undefined;
      const full =
        st.bypass ||
        (st.approval === "never" && st.sandbox === "danger-full-access");
      return full ? "yolo" : null;
    },
  },
});

// The flag at argv[i] applied to the state: the index of the last argv element it used, or -1 when it cannot be mapped.
function applyFlag({ spec, argv, st }, i) {
  const arg = String(argv[i]);
  const eq = arg.startsWith("--") ? arg.indexOf("=") : -1;
  const rule = spec.flags[eq > 0 ? arg.slice(0, eq) : arg];
  if (!rule) return -1;
  const [takesValue, apply] = rule;
  if (!takesValue) return eq < 0 && apply(st) ? i : -1;
  const at = eq > 0 ? i : i + 1;
  const value = eq > 0 ? arg.slice(eq + 1) : argv[at];
  return value !== undefined && apply(st, String(value)) ? at : -1;
}

// The options and positionals an argv names, or null when a flag in it cannot be mapped.
function readArgv(spec, argv) {
  const read = { spec, argv, st: {}, positional: [] };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = String(argv[i]);
    if (arg.startsWith("-") && arg !== "-") {
      i = applyFlag(read, i);
      if (i < 0) return null;
    } else {
      read.positional.push(arg);
    }
  }
  return read;
}

/**
 * @param {string} agent  the runtime launched (claude, codex, ...)
 * @param {string[]} argv the argv the run actually launched with (after the capture flags were added)
 * @returns {{model: ?string, reasoning_effort: ?string, permission_mode: ?string}|null} null: not faithfully mappable
 */
export function directLaunchOptions(agent, argv) {
  const spec = SPECS[resumeRuntimeName(agent)];
  const read = spec ? readArgv(spec, argv) : null;
  const permission = read && spec.permission(read.st, read.positional);
  return read && permission !== undefined
    ? {
        model: read.st.model ?? null,
        reasoning_effort: read.st.effort ?? null,
        permission_mode: permission,
      }
    : null;
}
