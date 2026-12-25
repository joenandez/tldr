import { readFileSync, realpathSync } from "node:fs";
import { isAbsolute, join, relative } from "node:path";

import { delegationFor } from "../provider_delegation.mjs";

// The real cwd when it is inside the agent dir, else null.
function realCwdInside(cwd, dir) {
  try {
    const realCwd = realpathSync(cwd);
    const rel = relative(realpathSync(dir), realCwd);
    return rel.startsWith("..") || isAbsolute(rel) ? null : realCwd;
  } catch {
    return null;
  }
}

// Academy spells runtimes claude_code / claude-code in agent.yaml and the directory; Helm's delegation says claude.
const HELM_RUNTIME = {
  claude_code: "claude",
  "claude-code": "claude",
  claude: "claude",
};
export const helmRuntimeOf = (name) => HELM_RUNTIME[name] ?? name;
// The runtimes the academy adapter has a launch variant for (its delegates.runtimes); anything else is stored as no
// runtime (resolved at run time).
const launchable = (runtime) =>
  delegationFor("academy").runtimes.includes(runtime);

export function runtimeFromAgentYaml(dir) {
  let yaml = "";
  try {
    yaml = readFileSync(join(dir, "agent.yaml"), "utf8");
  } catch {
    // no agent.yaml: claude is the default runtime
  }
  const named = /^runtime:\s*["']?([A-Za-z_-]+)["']?\s*(#.*)?$/m.exec(
    yaml,
  )?.[1];
  return named ? helmRuntimeOf(named) : "claude";
}

// An agent that creates a job from inside its Academy home would otherwise get
// plain `claude -p` or `codex`: its hooks and session registration never load.
// `requested` is the provider the caller named (undefined/null for none). Only
// none, claude and codex are rewritten; the requested runtime wins over
// agent.yaml. Returns the provider fields to merge in, or null when env, cwd or
// provider say leave the job alone. academy_runtime_source keeps a named
// runtime ("explicit", the only pin) apart from one read from agent.yaml
// ("inferred"); a run resolves an inferred or unstamped record from its home at run time.
export function academyProviderDefault(
  cwd,
  requested = null,
  env = process.env,
) {
  const agent = env.ACADEMY_AGENT_NAME;
  const dir = env.ACADEMY_AGENT_DIR;
  const rewritable =
    requested === null || requested === "claude" || requested === "codex";
  const eligible = rewritable && agent && dir;
  const realCwd = eligible ? realCwdInside(cwd, dir) : null;
  if (!realCwd) return null;
  const named = requested ?? runtimeFromAgentYaml(dir);
  // An inferred runtime no variant can launch is not pinned: the run resolves the home's runtime itself.
  const runtime = launchable(named) ? named : null;
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level: "info", event: "academy_provider_defaulted", params: { agent, runtime, cwd: realCwd, from: requested ?? "none" } })}\n`,
  );
  return {
    provider: "academy",
    provider_config: {
      academy_agent: agent,
      academy_runtime: runtime,
      academy_runtime_source: requested ? "explicit" : "inferred",
    },
  };
}

// A runtime the caller names is a pin they chose; "null" clears both.
export function explicitAcademyRuntime(value) {
  const runtime = value === "null" ? null : value;
  return {
    academy_runtime: runtime,
    academy_runtime_source: runtime === null ? null : "explicit",
  };
}

// The defaulted provider config with the caller's config over it.
export function withCallerProviderConfig(defaulted, caller) {
  return {
    ...defaulted,
    ...caller,
    ...((caller?.academy_runtime ?? null) !== null && {
      academy_runtime_source: "explicit",
    }),
  };
}
