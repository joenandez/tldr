// `tightbeam hooks install|uninstall` — idempotent, tagged, atomic merge
// of Tightbeam's five lifecycle hooks into a runtime's settings file.
// Adapted from helm/src/lib/bootstrap_hooks.mjs (marker-tagged matcher-
// less group, temp-then-rename write, one settings shape written to two
// paths — see the internal provenance record).
//
//   claude  ->  ~/.claude/settings.json
//   codex   ->  ~/.codex/hooks.json      (Claude-Code-shaped JSON)
//
// Codex has a SECOND, incompatible hook surface: `[hooks]` in
// ~/.codex/config.toml uses snake_case event names, argv arrays, and a
// hyphenated payload (`thread-id`, `session-id`). This installer targets
// hooks.json only and never writes config.toml.
//
// Two deliberate departures from the source, both about not damaging a
// file we do not own:
//
//  1. **Replace in place, never re-append.** Codex records per-entry trust
//     in config.toml under `[hooks.state."<hooks.json path>:<event>:<group
//     index>:<hook index>"]` — the key embeds the INDEX. Helm's planChanges
//     rebuilds the array as `[...filtered, desired]`, which shifts every
//     foreign group that followed ours and silently invalidates trust for
//     entries the installer never touched. Ours keeps every foreign group
//     at its original index and only ever appends when nothing of ours is
//     present.
//
//     UNINSTALL cannot make that promise, and does not pretend to:
//     deleting an element from the middle of an array shifts every
//     element behind it. So it reports the trust keys that shift
//     (shiftedCodexTrustKeys), and the CLI prints them, because the one
//     thing worse than a re-approval prompt is a silent one.
//  2. **No write when nothing changed.** Byte-identical re-install is a
//     stated exit criterion; comparing the serialized result against the
//     file's current bytes is the only way to guarantee it.

import {
  rmSync,
} from 'node:fs';
import { homedir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

// The runtime leaf is shared truth (the architecture contract §5): every runtime
// this installer touches — target set, settings paths, admission gates —
// resolves through a registry instance, never a local table. Admission
// itself lives in the leaf so registration and startup load enforce the
// same contract; the installer re-exports it as defense in depth.
import { admitHookContract, createRuntimeRegistry, DEFAULT_IDLE_WAKE, HOOK_ADMISSION_ERROR_CODES, IDLE_WAKE_MODES } from '../runtimes/registry.mjs';
import { REPLY_BINDING_POLICY } from '../protocol/reply_listener_policy.mjs';
import { unifiedPackageFrontDoorPath, unifiedPackageTightbeamPath } from './package_context.mjs';
import { CLAUDE_ENV, assertEnvObject, planEnv } from './claude_env.mjs';
import { hookInstallRuntimeIds, installCopilotHooks, planCopilotHookRollback } from './copilot_hooks_install.mjs';
import { isCopilotPluginHooksPath } from '../runtimes/copilot_contract.mjs';
import { CODEX_LIFECYCLE_COMPOSE_PATTERNS } from '../integrations/subspace_hooks.mjs';
import { atomicWriteHookSettings, readHookSettings, serializeHookSettings } from './hooks_install_io.mjs';

export { admitHookContract, HOOK_ADMISSION_ERROR_CODES };

export const TIGHTBEAM_MARKER = 'tightbeam-managed:runtime-hooks-v2';

// The Stop gate + wake listener pair of an idleWake 'background-hook' runtime
// is a new hook-contract generation, so only those two hooks carry v3. Every
// other entry — and therefore every byte Codex (a stop-hold runtime) reads —
// stays on v2: Codex keys hook trust by position and hash, so a marker bump
// there would silently de-trust every user's approved Tightbeam hooks.
export const BACKGROUND_WAKE_MARKER = 'tightbeam-managed:runtime-hooks-v3';

// Every marker generation this installer recognises as its own. A future
// generation appends here so an old install is cleanly replaced (and
// removed) instead of being left behind as a duplicate.
export const TIGHTBEAM_MARKERS = [TIGHTBEAM_MARKER, BACKGROUND_WAKE_MARKER, 'tightbeam-managed:runtime-hooks-v1'];

/**
 * Deprecated shim, kept only because doctor_checks.mjs (mid-repair by
 * another worker and off-limits here) still imports it to guess --runtime
 * tokens by settings-path equality. The registry-derived target set is
 * `registry.names()`; new consumers must not use this constant.
 */
export const RUNTIMES = ['claude', 'codex'];

// ---------------------------------------------------------------------------
// Admission gates live in src/runtimes/registry.mjs (admitHookContract):
// registration and startup load refuse an unsupported contract there, and
// bootstrapHooks re-checks every target before writing — one silent
// registration must never become a host-wide install outage.
// ---------------------------------------------------------------------------

function namedError(code, message) {
  const error = new Error(message);
  error.code = code;
  return error;
}

// The event map, matching helm/src/lib/bootstrap_hooks.mjs:46-50. The
// three direct events register the CLI verb, because a script that only
// re-invokes the CLI is a pass-through; the two tool-boundary events must
// stay shell so no Node process starts at every tool call.
export const HOOK_EVENTS = ['SessionStart', 'UserPromptSubmit', 'Stop', 'PreToolUse', 'PostToolUse'];
// Codex only: subagent lifetimes for the Stop hold's pending-bg record.
// APPENDED, so the five entries users already trusted keep their positions.
export const CODEX_HOOK_EVENTS = [...HOOK_EVENTS, 'SubagentStart', 'SubagentStop'];
const STOP_GUARD_TIMEOUT_SECONDS = 30;
const CLAUDE_RUNTIME_IDS = ['claude', 'claude-code'];
const STOP_LISTENER_TIMEOUT_SECONDS = Math.ceil(REPLY_BINDING_POLICY.maxParkMs / 1000) + 60;
// The background-hook gate only decides block/park/allow and hands off; it
// is synchronous, so a long timeout would hold the host's input queue again.

// How a waiting message reaches an idle session (runtime record
// capabilities.idleWake; modes and default are the registry's). Records that
// declare nothing hold the Stop hook.
function requireIdleWake(idleWake) {
  if (IDLE_WAKE_MODES.includes(idleWake)) return idleWake;
  throw namedError(
    'unsupported_idle_wake',
    `capabilities.idleWake "${idleWake}" has no hook install shape (supported: ${IDLE_WAKE_MODES.join(', ')})`,
  );
}

function recordIdleWake(record) {
  return requireIdleWake(record.capabilities?.idleWake ?? DEFAULT_IDLE_WAKE);
}

const DIRECT_VERBS = { SessionStart: 'session-start', UserPromptSubmit: 'user-prompt-submit', Stop: 'stop', SubagentStart: 'subagent-start', SubagentStop: 'subagent-stop' };
const SCRIPT_FILES = { PreToolUse: 'pre-tool-use', PostToolUse: 'post-tool-use' };

function repoRoot() {
  return path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
}

// Hooks run only from the unified package: its front door runs every hook
// verb, and for the two tool-boundary events the shipped shell gates. The
// standalone package, its activator, and its `~/.tightbeam/install` launcher
// were retired (items 17 and 33), so outside the unified package there is no
// command to install and the installer refuses by name.
function unifiedHookLaunchers(packageRoot) {
  const cli = unifiedPackageTightbeamPath(packageRoot);
  const frontDoor = unifiedPackageFrontDoorPath(packageRoot);
  if (cli === null || frontDoor === null) {
    throw namedError(
      'unified_package_missing',
      `no tldr-agents package at ${packageRoot} (libexec/component-dispatch is absent); Tightbeam hooks install only from the unified package`,
    );
  }
  return { cli, frontDoor };
}

// A settings command is a shell string. Quote anything outside the set of
// characters a shell passes through unchanged, so an install under a path
// with a space still produces a runnable command.
function shellQuote(value) {
  return /^[A-Za-z0-9_@%+=:,./-]+$/.test(value) ? value : `'${value.replaceAll("'", `'\\''`)}'`;
}

// A builtins-only view for callers that hold no registry (unit tests,
// direct library use). The CLI always passes a state-root-scoped instance.
let sharedBuiltinRegistry = null;
function builtinOnlyRegistry() {
  if (sharedBuiltinRegistry === null) {
    sharedBuiltinRegistry = createRuntimeRegistry({ stateRoot: '(builtins-only)' });
  }
  return sharedBuiltinRegistry;
}

/**
 * The settings file a runtime record declares, resolved against `home`.
 * Builtins ship home-relative paths ('.claude/settings.json'), which is why
 * a relative manifest path joins home too; '~/…' expands the same way
 * doctor resolves it. Bare '~' would resolve to the home directory itself —
 * a rename onto $HOME — and a '~user' form has no resolution Tightbeam
 * owns; both are named refusals rather than silent joins.
 */
export function recordSettingsPath(record, home = homedir()) {
  const declared = record.hooksInstall.settingsPath;
  if (declared.startsWith('~/')) return path.join(home, declared.slice(2));
  if (declared.startsWith('~')) {
    throw namedError('invalid_settings_path', `hooksInstall.settingsPath "${declared}" does not name a settings file (bare "~" and "~user" forms are unsupported); declare an absolute or home-relative path`);
  }
  return path.isAbsolute(declared) ? declared : path.join(home, declared);
}

/**
 * The settings file for one runtime id — canonical, legacy alias, or
 * registered manifest id — as resolved through `registry`. An unknown id is
 * a named rejection, never a fallback to defaults.
 */
export function settingsPathFor(runtime, home = homedir(), registry = builtinOnlyRegistry()) {
  const record = registry.get(runtime);
  if (!record) {
    throw namedError('unknown_runtime', `unknown runtime: ${runtime} (registered runtimes: ${registry.names().join(', ')})`);
  }
  return recordSettingsPath(record, home);
}

/**
 * One hook's shell command line. `runtimeBinding` is set only for
 * manifest-origin runtimes: their command lines append
 * `--runtime <canonical-id>` so downstream identity never sniffs — a Grok
 * or Muse hook reading Claude-shaped config would otherwise resolve as
 * claude-code and corrupt endpoint identity. Builtins keep their exact
 * historical bytes.
 */
export function hookCommandFor(event, {
  packageRoot = path.resolve(repoRoot(), '..'),
  runtimeBinding,
} = {}) {
  if (!DIRECT_VERBS[event] && !SCRIPT_FILES[event]) throw new Error(`unknown hook event: ${event}`);
  // Every hook runs through the tldr; front door
  // (`tldr-agents messaging hook <event>`), as the plugin's hooks.json does.
  // It runs the same hook verb, and for the two tool-boundary events the same
  // shell gates, so the watermark fast path still starts no Node process.
  if (DIRECT_VERBS[event]) return directHookCommand(DIRECT_VERBS[event], { packageRoot, runtimeBinding });
  const { cli, frontDoor } = unifiedHookLaunchers(packageRoot);
  const runtimeEnvironment = runtimeBinding === undefined ? '' : `TIGHTBEAM_RUNTIME=${shellQuote(runtimeBinding)} `;
  // The binding reaches the shell as data, preserving its watermark fast
  // path. Only the script's slow path starts the package CLI with --runtime.
  return `TIGHTBEAM_CLI=${shellQuote(cli)} ${runtimeEnvironment}${shellQuote(frontDoor)} messaging hook ${SCRIPT_FILES[event]}`;
}

// A front-door `messaging hook <verb>` command line; manifest runtimes get
// the same `--runtime <id>` binding on every direct verb.
function directHookCommand(verb, { packageRoot = path.resolve(repoRoot(), '..'), runtimeBinding } = {}) {
  const { frontDoor } = unifiedHookLaunchers(packageRoot);
  const binding = runtimeBinding === undefined ? '' : ` --runtime ${shellQuote(runtimeBinding)}`;
  return `${shellQuote(frontDoor)} messaging hook ${verb}${binding}`;
}

// background-hook: a synchronous gate (`stop --handoff`) decides and returns
// at once, and an async-rewake listener (`wake-listen`) holds the park, so
// the host's input queue (task notifications, queued prompts) is never held
// behind a parked Stop hook.
function backgroundWakeStopHooks(options) {
  return [
    { type: 'command', command: directHookCommand('stop --handoff --wait-mode explicit', options), timeout: STOP_GUARD_TIMEOUT_SECONDS, _tightbeam: BACKGROUND_WAKE_MARKER },
    {
      type: 'command',
      command: directHookCommand('wake-listen', options),
      async: true,
      asyncRewake: true,
      timeout: STOP_LISTENER_TIMEOUT_SECONDS,
      _tightbeam: BACKGROUND_WAKE_MARKER,
    },
  ];
}

// Claude Code's canonical hooks structure, which Codex 0.148.0 reads
// unchanged from ~/.codex/hooks.json:
//   { "hooks": { "<Event>": [ { "hooks": [ { "type": "command", ... } ] } ] } }
// Refreshed Stop selects explicit waiting; background-hook also keeps its
// handoff lane; stable positions preserve sibling Codex trust, not changed commands.
export function buildHookGroup(event, options = {}) {
  const idleWake = event === 'Stop' ? requireIdleWake(options.idleWake ?? DEFAULT_IDLE_WAKE) : null;
  if (idleWake === 'background-hook') return { hooks: backgroundWakeStopHooks(options) };
  const hook = { type: 'command', command: event === 'Stop' ? directHookCommand('stop --wait-mode explicit', options) : hookCommandFor(event, options), _tightbeam: TIGHTBEAM_MARKER };
  if (event === 'Stop') hook.timeout = STOP_GUARD_TIMEOUT_SECONDS;
  return { hooks: [hook] };
}

function isTightbeamGroup(group) {
  if (!group || !Array.isArray(group.hooks)) return false;
  return group.hooks.some(isTightbeamHook);
}

// The exact command lines this installer writes. Claude Code drops keys it does
// not know when it rewrites settings.json, so the marker alone misses our hooks.
const FRONT_DOOR_HOOK = /^(?:TIGHTBEAM_(?:CLI|RUNTIME)=(?:'[^']+'|[^\s']+) )*(?:'\/[^']+\/bin\/tldr-agents'|\/[^\s']+\/bin\/tldr-agents) messaging hook [a-z-]+(?: --[a-z-]+(?: [\w-]+)?)*$/;

export function isTightbeamHook(hook) {
  return Boolean(hook) && (TIGHTBEAM_MARKERS.includes(hook._tightbeam) || FRONT_DOOR_HOOK.test(hook.command));
}

/** True when a settings value holds any hook this installer wrote. */
export function hasTightbeamHooks(settings) {
  return Object.values(settings?.hooks ?? {}).some((groups) => Array.isArray(groups) && groups.some(isTightbeamGroup));
}

// Claude's tldr plugin registers the same hooks; a settings copy would run each event twice.
function claudePluginEnabled(settings) {
  return Object.entries(settings?.enabledPlugins ?? {}).some(([id, enabled]) => id.startsWith('tldr@') && enabled === true);
}

function isCompatibleCodexLifecycleGroup(event, group) {
  const commands = group?.hooks
    ?.map?.((hook) => hook?.command)
    .filter((command) => typeof command === 'string');
  if (!commands) return false;
  const patterns = CODEX_LIFECYCLE_COMPOSE_PATTERNS[event] ?? [];
  return commands.some((command) => patterns.some((pattern) => command.includes(pattern)));
}

// Codex names an event in a trust key the way it names it in config.toml:
// snake_case. Derived rather than tabulated so a new entry in HOOK_EVENTS
// cannot silently produce a key that names nothing.
function codexEventKey(event) {
  return event.replace(/([a-z0-9])([A-Z])/g, '$1_$2').toLowerCase();
}

/**
 * The `[hooks.state."…"]` trust keys an uninstall invalidates, in the
 * order they appear in the file: every hook from our group's index to the
 * end of the event array, because removing ours shifts all of them down
 * one and Codex keys trust by position. An event where nothing followed
 * ours shifts nothing and yields no key.
 *
 * Reads the settings value as it is BEFORE the removal — the keys name
 * positions the user already approved.
 */
export function shiftedCodexTrustKeys(file, settingsValue) {
  const hooks = settingsValue?.hooks;
  const keys = [];
  if (!hooks || typeof hooks !== 'object' || Array.isArray(hooks)) return keys;
  for (const event of CODEX_HOOK_EVENTS) {
    const groups = Array.isArray(hooks[event]) ? hooks[event] : [];
    const removedAt = groups.findIndex((group) => isTightbeamGroup(group));
    if (removedAt < 0 || removedAt === groups.length - 1) continue;
    for (let group = removedAt; group < groups.length; group += 1) {
      const entries = Array.isArray(groups[group]?.hooks) ? groups[group].hooks : [];
      for (let hook = 0; hook < entries.length; hook += 1) keys.push(`${file}:${codexEventKey(event)}:${group}:${hook}`);
    }
  }
  return keys;
}

/**
 * Computes the next settings value and a per-event change list. Pure: it
 * neither reads nor writes the filesystem, so every merge case is
 * reachable from a unit test.
 */
export function planChanges(settings, action, options = {}) {
  const next = structuredClone(settings.value ?? {});
  if (!next.hooks || typeof next.hooks !== 'object' || Array.isArray(next.hooks)) next.hooks = {};
  const changes = [];
  const hookAction = options.pluginOwnsHooks ? 'uninstall' : action;

  for (const event of options.events ?? HOOK_EVENTS) {
    const existing = Array.isArray(next.hooks[event]) ? next.hooks[event] : [];

    if (hookAction === 'install') {
      const desired = buildHookGroup(event, options);
      const ours = existing.filter(isTightbeamGroup);
      if (ours.length === 0) {
        const compatibleIndex = options.composeCodexLifecycle
          ? existing.findIndex((group) => isCompatibleCodexLifecycleGroup(event, group))
          : -1;
        if (compatibleIndex >= 0) {
          next.hooks[event] = existing.map((group, index) =>
            index === compatibleIndex ? { ...group, hooks: [...group.hooks, ...desired.hooks] } : group,
          );
          changes.push({ event, op: 'add', command: desired.hooks[0].command });
          continue;
        }
        // Append: every foreign group keeps its index.
        next.hooks[event] = [...existing, desired];
        changes.push({ event, op: 'add', command: desired.hooks[0].command });
        continue;
      }
      // Replace only our handler in place, preserving any foreign handlers
      // composed into the same Codex lifecycle group.
      let seen = false;
      const merged = existing
        .map((group) => {
          if (!Array.isArray(group.hooks)) return group;
          return {
            ...group,
            hooks: group.hooks.flatMap((hook) => {
              if (!isTightbeamHook(hook)) return [hook];
              if (seen) return [];
              seen = true;
              return desired.hooks;
            }),
          };
        })
        .filter((group) => !Array.isArray(group.hooks) || group.hooks.length > 0);
      next.hooks[event] = merged;
      // Compare every owned command, not just the first: a Stop pair whose
      // gate is current but whose listener is missing still needs a refresh.
      const previousCommands = ours.flatMap((group) => group.hooks).filter(isTightbeamHook).map((hook) => hook.command);
      const previous = previousCommands[0];
      const unchanged = ours.length === 1
        && previousCommands.join('\n') === desired.hooks.map((hook) => hook.command).join('\n');
      changes.push(
        unchanged
          ? { event, op: 'noop', command: desired.hooks[0].command }
          : { event, op: 'refresh', from: previous, to: desired.hooks[0].command },
      );
      continue;
    }

    const kept = existing
      .map((group) =>
        Array.isArray(group.hooks)
          ? { ...group, hooks: group.hooks.filter((hook) => !isTightbeamHook(hook)) }
          : group,
      )
      .filter((group) => !Array.isArray(group.hooks) || group.hooks.length > 0);
    changes.push({ event, op: kept.length === existing.length ? 'absent' : 'remove' });
    if (kept.length === 0) delete next.hooks[event];
    else next.hooks[event] = kept;
  }

  if (Object.keys(next.hooks).length === 0) delete next.hooks;
  const envChanges = options.env ? planEnv(next, action, options.env) : undefined;
  return { next, changes, envChanges };
}

/**
 * Installs or removes Tightbeam's hook group for one runtime or every
 * runtime the registry holds. `registry` is a createRuntimeRegistry
 * instance; without one, only the builtins are visible. Fail-closed by
 * construction: every target is resolved through the registry, admitted
 * against the v1 hook contract, and checked for settings-path collisions
 * BEFORE any write, so a rejected admission leaves no settings file and no
 * partial state anywhere. Returns a report the CLI prints; writes nothing
 * when `dryRun` is set or when the resulting bytes are identical to what is
 * already on disk.
 *
 * `settingsFile` is the rollback escape for uninstall only: deleting the
 * manifest file is the documented registration rollback, which strands the
 * runtime's installed hook groups with no registry record left to name
 * them. With it, uninstall skips registry resolution entirely and removes
 * entries purely by TIGHTBEAM marker — tag-scoped removal cannot damage
 * foreign content — at exactly the path given.
 */
export function bootstrapHooks({ action, runtime = null, dryRun = false, home = homedir(), packageRoot = path.resolve(repoRoot(), '..'), registry, settingsFile } = {}) {
  if (action !== 'install' && action !== 'uninstall') {
    throw new Error(`action must be install or uninstall (got ${action})`);
  }
  if (settingsFile !== undefined) {
    if (action !== 'uninstall') {
      throw namedError('settings_file_requires_uninstall', '--settings-file removes tagged entries from an explicit file and is supported for uninstall only');
    }
    if (typeof settingsFile !== 'string' || settingsFile.length === 0) {
      throw namedError('invalid_settings_file', '--settings-file requires a non-empty path');
    }
    if (runtime === null) {
      throw namedError('settings_file_requires_runtime', '--settings-file requires --runtime <id> to name the stranded runtime');
    }
    if (isCopilotPluginHooksPath(settingsFile)) {
      throw namedError('copilot_plugin_source_owned', `${settingsFile} is a source-owned Copilot plugin artifact; unregister its runtime instead of editing it`);
    }
  }

  const activeRegistry = registry ?? builtinOnlyRegistry();
  const requestedIds = hookInstallRuntimeIds(activeRegistry, { action, runtime, settingsFile });

  // Phase 1 — resolve and admit everything. Nothing below this loop writes.
  const targets = [];
  for (const id of requestedIds) {
    if (settingsFile !== undefined) {
      // Escape mode: no registry record exists to admit or collide with;
      // the marker tag is the only thing we match on.
      targets.push({ id, record: null, file: settingsFile });
      continue;
    }
    const record = activeRegistry.get(id);
    if (!record) {
      throw namedError('unknown_runtime', `unknown runtime: ${id} (registered runtimes: ${activeRegistry.names().join(', ')})`);
    }
    const admission = admitHookContract(record);
    if (!admission.ok) throw namedError(admission.code, admission.message);

    // Two runtimes writing one settings file would corrupt each other's
    // groups, so a declared path must be unique across everything we could
    // ever write to. Records that could not themselves be admitted never
    // receive our writes and therefore cannot collide with anyone.
    const file = recordSettingsPath(record, home);
    for (const other of activeRegistry.list()) {
      if (other.id === record.id || !admitHookContract(other).ok) continue;
      if (recordSettingsPath(other, home) === file) {
        throw namedError('settings_path_collision', `runtime "${record.id}" declares settings path ${file}, which runtime "${other.id}" already owns`);
      }
    }
    // Resolved here, before any write, so a mode the installer cannot shape
    // refuses the whole invocation like any other admission failure.
    targets.push({ id: record.id, record, file });
    // A non-object env refuses the whole invocation, so no runtime is written.
    if (action === 'install' && CLAUDE_RUNTIME_IDS.includes(record.id)) assertEnvObject(readHookSettings(file).value);
  }

  const report = [];
  for (const { id, record, file } of targets) {
    if (installCopilotHooks({ action, id, record, file, packageRoot, dryRun, report })) continue;
    const idleWake = record === null ? undefined : recordIdleWake(record);
    const options = {
      packageRoot,
      runtimeBinding: record !== null && record.origin !== 'builtin' ? id : undefined,
      composeCodexLifecycle: id === 'codex',
      events: id === 'codex' ? CODEX_HOOK_EVENTS : HOOK_EVENTS,
      idleWake,
      env: CLAUDE_RUNTIME_IDS.includes(id) ? CLAUDE_ENV : undefined,
    };
    const originalSettings = readHookSettings(file);
    options.pluginOwnsHooks = action === 'install' && CLAUDE_RUNTIME_IDS.includes(id) && claudePluginEnabled(originalSettings.value);
    const copilotRollback = settingsFile !== undefined
      ? planCopilotHookRollback(originalSettings)
      : null;
    const settings = copilotRollback === null
      ? originalSettings
      : { ...originalSettings, value: copilotRollback.next };
    const { next, changes, envChanges } = planChanges(settings, action, options);
    const contents = serializeHookSettings(next);
    const entry = {
      runtime: id,
      file,
      settings_existed: settings.exists,
      changes: [
        ...(copilotRollback?.changes.filter((change) => change.op === 'remove') ?? []),
        ...changes,
      ],
    };
    if (idleWake !== undefined) entry.idle_wake = idleWake;
    if (envChanges !== undefined) entry.env_changes = envChanges;
    if (action === 'uninstall' && id === 'codex') {
      // Codex trust records live in config.toml keyed by index; that
      // machinery is a special case BY ID and belongs to no other runtime,
      // however Claude-shaped its settings file.
      const trustKeys = shiftedCodexTrustKeys(file, settings.value);
      if (trustKeys.length > 0) entry.codex_trust_keys = trustKeys;
    }

    if (dryRun) {
      entry.status = 'dry_run';
      entry.preview = next;
    } else if (settings.exists && settings.raw === contents) {
      entry.status = 'unchanged';
    } else if (action === 'uninstall' && settings.exists && Object.keys(next).length === 0) {
      // A file that holds nothing but our hooks is one we created; leaving
      // an empty husk behind is not "removes only Tightbeam entries".
      rmSync(file, { force: true });
      entry.status = 'removed';
    } else if (!settings.exists && Object.keys(next).length === 0) {
      entry.status = 'absent';
    } else {
      atomicWriteHookSettings(file, contents);
      entry.status = 'written';
    }
    report.push(entry);
  }

  return { ok: true, action, dry_run: dryRun, marker: TIGHTBEAM_MARKER, report };
}
