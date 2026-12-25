// The runtime table every scheduled wake is checked against: home env var, defaults sources, wake
// permission level and option argv per runtime. Shared by the binding stamp and the wake plan (scheduled_resume.mjs).

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";

import { PROVIDER_SPECS, RUNTIME_SPECS } from "./runtime_option_catalog.mjs";

const sha = (text) => createHash("sha256").update(text).digest("hex");

// Key-sorted JSON, so the same keys always hash the same.
export function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

// Defaults sources. Each reduces one file of the runtime's home to the text that is hashed. A file that is not valid
// JSON hashes whole, so any byte change still shows.
const wholeFile = (text) => text;
const jsonKeys = (keys) => (text) => {
  let doc;
  try {
    doc = JSON.parse(text);
  } catch {
    return text;
  }
  if (!doc || typeof doc !== "object" || Array.isArray(doc)) return text;
  return canonical(
    Object.fromEntries(keys.map((key) => [key, doc[key] ?? null])),
  );
};
// shortcut: a line match on top-level keys (before the first [table]); a model set in a [profiles.x] table is not seen
// beyond the `profile` name. Move to a TOML parser when one is a dependency.
const CODEX_KEYS = /^(model|model_reasoning_effort|profile)\s*=\s*(.*?)\s*$/;
const codexTopLevel = (text) => {
  const lines = [];
  for (const line of text.split(/\r?\n/)) {
    if (/^\s*\[/.test(line)) break;
    const match = CODEX_KEYS.exec(line.trim());
    if (match) lines.push(`${match[1]}=${match[2]}`);
  }
  return lines.sort().join("\n");
};

// agent.yaml: only the top-level lines the Academy home's runtime follows (runtime, model, effort); a comment, another
// key or a nested key is not a launch default. shortcut: a line match, not a YAML parser (a trailing `# comment` after a
// value counts as part of it); move to a parser when one is a dependency.
const AGENT_YAML_KEYS = /^(runtime|model|effort)\s*:\s*(.*?)\s*$/;
const agentYamlTop = (text) =>
  text
    .split(/\r?\n/)
    .flatMap((line) => {
      const match = AGENT_YAML_KEYS.exec(line);
      return match ? [`${match[1]}=${match[2]}`] : [];
    })
    .sort()
    .join("\n");
const AGENT_YAML = "agent.yaml";

const ID = /^[^\s-][^\s]*$/;
const oneOf = (values) => (value) => values.includes(value);
const modelOption = (render) => ({ valid: (v) => ID.test(v), render });
const effortOption = (values, render) => ({ valid: oneOf(values), render });

/**
 * One row per runtime a scheduled session can be woken on.
 * - homeVar / homeDir: the env var that moves the runtime's config home, and its default under $HOME.
 * - defaults: [file, reducer] the wake would read as defaults.
 * - wakeLevel: the permission every wake transport of this runtime runs with. All are full access: claude
 *   --dangerously-skip-permissions, codex --approval-policy never --sandbox danger-full-access, copilot
 *   --permission-mode approve-all, pi has no gate.
 * - wakeMode: where a transport's permission is the request's own (copilot: the endpoint's academy_permission_mode),
 *   the mode a wake would run with; the plan compares its level with the saved one instead of assuming wakeLevel.
 * - options: how a pinned model / effort render as argv, absent where the runtime takes none.
 * - anchor: the runtime-args element the option argv goes in front of.
 */
export const RESUME_RUNTIMES = Object.freeze({
  "claude-code": {
    homeVar: "CLAUDE_CONFIG_DIR",
    homeDir: ".claude",
    defaults: ["settings.json", jsonKeys(["model", "modelSettings", "env"])],
    wakeLevel: "full",
    anchor: "-p",
    options: {
      model: modelOption(PROVIDER_SPECS.claude.model.render),
      reasoning_effort: effortOption(
        PROVIDER_SPECS.claude.reasoning_effort.values,
        PROVIDER_SPECS.claude.reasoning_effort.render,
      ),
    },
  },
  codex: {
    homeVar: "CODEX_HOME",
    homeDir: ".codex",
    defaults: ["config.toml", codexTopLevel],
    wakeLevel: "full",
    // `codex app-server` under a run host: config overrides go in front of the subcommand.
    anchor: "app-server",
    options: {
      model: modelOption(PROVIDER_SPECS.codex.model.render),
      reasoning_effort: effortOption(
        PROVIDER_SPECS.codex.reasoning_effort.values,
        PROVIDER_SPECS.codex.reasoning_effort.render,
      ),
    },
  },
  copilot: {
    homeVar: "COPILOT_HOME",
    homeDir: ".copilot",
    defaults: ["config.json", wholeFile], // JSONC: a whole-file hash
    wakeLevel: "full",
    wakeMode: ({ permissionMode }) => permissionMode,
    anchor: "-p",
    options: {},
  },
  pi: {
    // ENV_AGENT_DIR in the installed @earendil-works/pi-coding-agent config.js; default ~/.pi/agent.
    homeVar: "PI_CODING_AGENT_DIR",
    homeDir: join(".pi", "agent"),
    defaults: [
      "settings.json",
      jsonKeys(["defaultProvider", "defaultModel", "defaultThinkingLevel"]),
    ],
    wakeLevel: "full",
    anchor: "-p",
    options: {
      model: modelOption(RUNTIME_SPECS.pi.model.render),
      reasoning_effort: effortOption(
        RUNTIME_SPECS.pi.reasoning_effort.values,
        RUNTIME_SPECS.pi.reasoning_effort.render,
      ),
    },
  },
});

// Rows written under a legacy name still compare equal to the canonical one (messaging LEGACY_RUNTIME_ALIASES).
const LEGACY = { claude: "claude-code", claude_code: "claude-code" };
export const resumeRuntimeName = (name) => LEGACY[name] ?? name;

const expandHome = (value, home) =>
  value === "~" || value.startsWith("~/") ? join(home, value.slice(1)) : value;

/** The runtime's config dir for an env: { explicit, dir }. explicit is the env var's absolute path, else null. */
export function resolveRuntimeHome(runtime, env = {}) {
  const entry = RESUME_RUNTIMES[runtime];
  const home = env.HOME || homedir();
  const set = env[entry.homeVar];
  const explicit =
    typeof set === "string" && set ? resolve(expandHome(set, home)) : null;
  return { explicit, dir: explicit ?? join(home, entry.homeDir) };
}

const hashed = (readFile, path, reduce = wholeFile) => {
  let text;
  try {
    text = readFile(path);
  } catch (error) {
    if (error?.code === "ENOENT") return "absent";
    throw error;
  }
  return sha(reduce(String(text)));
};

/** The absolute path of each defaults source: the runtime's own file under its home, plus an Academy home's agent.yaml. */
export function defaultsPaths({ runtime, env, academyDir = null }) {
  const [file] = RESUME_RUNTIMES[runtime].defaults;
  const paths = { [file]: join(resolveRuntimeHome(runtime, env).dir, file) };
  if (academyDir) paths[AGENT_YAML] = join(academyDir, AGENT_YAML);
  return paths;
}

// A hold may hand the message to a cold replacement, which starts with the wake's own env. When the run's runtime
// config file (saved in its binding) is not the one that env resolves, that replacement would answer from another home
// (a saved home var, a different HOME): mark it, and the resumer keeps the refusal. An Academy home travels
// with the endpoint; an unknown binding stays unmarked.
export function withForeignHome(held, { binding, saved, entry, env }) {
  const paths = binding?.defaults_paths;
  if (binding?.home?.kind !== "runtime" || !entry || !paths) return held;
  const [file] = entry.defaults;
  const here = defaultsPaths({ runtime: saved, env: env ?? {} })[file];
  return here === paths[file] ? held : { ...held, foreign_home: true };
}

/**
 * sha256 per source in `paths` ({name: absolute path}, as defaultsPaths gives at the stamp and the binding keeps for
 * the wake). A missing file is "absent". Values are hashes; contents are never kept or logged.
 */
export function defaultsFingerprint({
  runtime,
  paths,
  readFile = (path) => readFileSync(path, "utf8"),
}) {
  const [file, reduce] = RESUME_RUNTIMES[runtime].defaults;
  const reducer = (name) =>
    (name === file && reduce) ||
    (name === AGENT_YAML && agentYamlTop) ||
    wholeFile;
  return Object.fromEntries(
    Object.entries(paths).map(([name, path]) => [
      name,
      hashed(readFile, path, reducer(name)),
    ]),
  );
}
