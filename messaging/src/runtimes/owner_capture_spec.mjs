// The one owner-capture spec per runtime, read by the hook that captures an
// owner and by the daemon that accepts it (a runtimes leaf: neither imports
// the other). A spec names three facts: the `source` stamped on the owner
// tuple, the process names that can own the session's transcript, and whether
// a Codex app-server relay needs its special resolution.
//
// The process names are the runtime's own binary or, unless the spec says
// otherwise, `node` (an npm-installed runtime). Everything else between the
// hook and the runtime is a relay and is walked past.

import path from "node:path";

import { BUILTIN_RUNTIMES } from "./builtins.mjs";
import { createRuntimeRegistry } from "./registry.mjs";

import {
  COPILOT_OWNER_CAPTURE_SOURCE,
  COPILOT_OWNER_COMMAND,
  isPackageBoundCopilotRecord,
} from "./copilot_wake_contract.mjs";

// The runtime's own binary: `codex` or a platform-suffixed Codex build.
export const CODEX_COMMAND = /^codex(-(aarch64|x86_64|arm64)-[a-z0-9_-]+)?$/i;

const spec = (
  source,
  command,
  { node = true, appServer = false, name = null } = {},
) => Object.freeze({ source, command, node, appServer, name });

// Stored rows keep these exact strings: never derive them from an id.
export const BUILTIN_OWNER_SPECS = Object.freeze({
  codex: spec("codex-hook", CODEX_COMMAND, { appServer: true, name: "codex" }),
  "claude-code": spec("claude-hook", /^claude$/i, { name: "claude" }),
});
const LEGACY_ALIASES = Object.freeze({ claude: "claude-code" });
const COPILOT_SPEC = spec(COPILOT_OWNER_CAPTURE_SOURCE, COPILOT_OWNER_COMMAND, {
  node: false,
  name: "copilot",
});

function builtinSpec(runtime) {
  const id = Object.hasOwn(LEGACY_ALIASES, runtime)
    ? LEGACY_ALIASES[runtime]
    : runtime;
  return Object.hasOwn(BUILTIN_OWNER_SPECS, id)
    ? BUILTIN_OWNER_SPECS[id]
    : null;
}

const escapeRegExp = (text) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

// Relays and launchers: a record naming one as its command would make the
// short-lived relay the owner, and its exit would read as the session's.
const RELAY_COMMANDS = new Set(["sh", "bash", "zsh", "dash", "env", "npx"]);

/**
 * The spec for `runtime`, or null when it cannot capture an owner: a builtin by
 * id; the package-bound Copilot record; any other registry record with a real
 * `command`, which gets `<id>-hook` and that command (or `node`). An unknown
 * runtime, a Copilot record that is not this package's, a record with no
 * command and one whose command is a shell or launcher capture nothing, so
 * the daemon never resumes them on a liveness guess.
 */
export function ownerCaptureSpec(runtime, record = null) {
  return (
    builtinSpec(runtime) ??
    (isPackageBoundCopilotRecord(record) ? COPILOT_SPEC : commandSpec(record))
  );
}

// Pure of the filesystem: nothing here can read a binding.
function commandSpec(record) {
  const name =
    typeof record?.command === "string" ? path.basename(record.command) : "";
  if (
    typeof record?.id !== "string" ||
    record.hooksInstall?.format === "copilot-json" ||
    name === "" ||
    RELAY_COMMANDS.has(name)
  )
    return null;
  return spec(`${record.id}-hook`, new RegExp(`^${escapeRegExp(name)}$`), {
    name,
  });
}

/**
 * The executable names that can hold a session for these registry records:
 * each record's own command plus the launchers every runtime is started
 * through (`node`, `academy`). Holding is not capture: every copilot-json
 * record names `copilot` bound or not (a missed holder loses mail), and
 * nothing here reads the binding, so no binding result is ever cached.
 */
export function agentHolderNames(records) {
  const names = new Set(["node", "academy"]);
  for (const record of records) {
    const isCopilot = record.hooksInstall?.format === "copilot-json";
    const name = isCopilot
      ? COPILOT_SPEC.name
      : (builtinSpec(record.id) ?? commandSpec(record))?.name;
    if (name) names.add(name);
  }
  return [...names];
}

/** Whether a process named `name` can own the session this spec captures. */
export function isOwnerCommand(ownerSpec, name) {
  return (ownerSpec.node && name === "node") || ownerSpec.command.test(name);
}

/**
 * Whether a STORED row of `runtime` may carry `source`, judged registry-free
 * so every reader agrees. A builtin is exact; any other runtime may carry its
 * own `<id>-hook` or the Copilot source, and never another runtime's.
 */
export function isOwnerCaptureSourceFor(runtime, source) {
  const builtin = builtinSpec(runtime);
  if (builtin) return source === builtin.source;
  return (
    source === COPILOT_OWNER_CAPTURE_SOURCE || source === `${runtime}-hook`
  );
}

const SHELLS = ["sh", "bash", "zsh", "dash"];
const alternation = (names) =>
  names
    .map((name) =>
      name === "node" ? "node(?:\\d+(?:\\.\\d+)*)?" : escapeRegExp(name),
    )
    .join("|");

/**
 * The two matchers the busy-over-exited-owner hold uses, from the registry's
 * holder names: `beforeSession` finds an agent binary in the words ahead of a
 * session flag (capture group 1 is the binary), `comm` picks the processes whose
 * argv is worth reading (the agent binaries and the shells that script them).
 */
export function agentHolderPatterns(records) {
  const names = agentHolderNames(records);
  return {
    beforeSession: new RegExp(`(?:^|\\/)(${alternation(names)})(?=\\s|$)`),
    comm: new RegExp(`^-?(${alternation([...names, ...SHELLS])})$`),
  };
}

const patternsByRegistry = new WeakMap(); // registry instance -> patterns
const builtinRegistries = new WeakMap(); // a context with no registry -> the builtin one

/**
 * `agentHolderPatterns` for the daemon context's registry, built once per
 * registry instance (a runtime.register swaps the instance, so it is rebuilt).
 * A context with no registry holds the builtin runtimes only.
 */
export function holderPatternsFor(context) {
  const registry = context.runtimeRegistry ?? builtinRegistryFor(context);
  if (!patternsByRegistry.has(registry))
    patternsByRegistry.set(registry, agentHolderPatterns(registry.list()));
  return patternsByRegistry.get(registry);
}

// No registry on the context: the builtin runtimes' records, whether or not a
// stateRoot is there to build a registry from (a pass is never aborted for it).
function builtinRegistryFor(context) {
  if (!builtinRegistries.has(context)) {
    let registry;
    try {
      registry = createRuntimeRegistry({ stateRoot: context.stateRoot });
    } catch (error) {
      context.logger?.warn?.({
        event: "holder_patterns_builtin_fallback",
        params: { has_state_root: Boolean(context.stateRoot) },
        error: error.message,
        status: "degraded",
      });
      registry = { list: () => Object.values(BUILTIN_RUNTIMES) };
    }
    builtinRegistries.set(context, registry);
  }
  return builtinRegistries.get(context);
}
