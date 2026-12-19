// Codex's own verdict on hook trust (`hooks/list`) and its own view of config.toml (`config/read`),
// from one `codex app-server` session. Read-only.
import fs from "node:fs";
import path from "node:path";

import {
  APP_SERVER_TIMEOUT_MS,
  CodexUnavailable,
  withCodexAppServer,
} from "./codex_app_server.mjs";

export const VERDICT_TIMEOUT_MS = APP_SERVER_TIMEOUT_MS;

// Every hook of a hooks/list result, or null when the result does not have Codex's shape.
function listedHooks(result) {
  const entries = result?.data;
  if (!Array.isArray(entries)) return null;
  if (!entries.every((entry) => Array.isArray(entry?.hooks))) return null;
  const hooks = entries.flatMap((entry) => entry.hooks);
  return hooks.every((hook) => typeof hook?.key === "string") ? hooks : null;
}

const isObject = (value) =>
  Boolean(value) && typeof value === "object" && !Array.isArray(value);

// The answer to `method`, or a CodexUnavailable naming what went wrong.
async function ask(call, { method, params, shape }) {
  const message = await call(method, params);
  if (message.error)
    throw new CodexUnavailable(
      "unavailable",
      `codex error: ${message.error.message}`,
    );
  const value = shape(message.result);
  if (value === null)
    throw new CodexUnavailable(
      "unavailable",
      `codex ${method} gave a malformed answer`,
    );
  return value;
}

// The user config layer Codex reads and writes: its file, version (for an optimistic write) and values.
function userLayer(read) {
  const layer = (read.layers ?? []).find((l) => l?.name?.type === "user");
  if (!layer) return null;
  return {
    file: layer.name.file,
    version: layer.version,
    config: layer.config,
  };
}

/**
 * Resolves (never rejects) to one of:
 *   { source: "codex", hooks, config, userLayer }
 *       hooks: [{ key, pluginId, sourcePath, enabled, currentHash, trustStatus, ... }]
 *       config: Codex's effective config; userLayer: { file, version, config } or null
 *   { source: "absent" }         no `codex` binary
 *   { source: "unavailable", reason }
 * `currentHash` is "<declaration hash>/<bundle hash>", Codex's own values.
 */
export async function codexHooksVerdict({
  codexHome,
  cwd = process.cwd(),
  timeoutMs = VERDICT_TIMEOUT_MS,
  spawner,
  env = process.env,
} = {}) {
  try {
    return await withCodexAppServer(
      async (call) => {
        const hooks = await ask(call, {
          method: "hooks/list",
          params: { cwds: [cwd] },
          shape: listedHooks,
        });
        const read = await ask(call, {
          method: "config/read",
          params: { includeLayers: true },
          shape: (r) => (isObject(r?.config) ? r : null),
        });
        return {
          source: "codex",
          hooks,
          config: read.config,
          userLayer: userLayer(read),
        };
      },
      { codexHome, timeoutMs, spawner, env },
    );
  } catch (error) {
    return error.source === "absent"
      ? { source: "absent" }
      : { source: "unavailable", reason: error.message };
  }
}

/**
 * Asks Codex to apply `edits` (config/batchWrite) to its user config, only if it is still at
 * `expectedVersion`. Resolves to { ok: true } or { ok: false, conflict, refused, reason }: refused
 * means Codex answered with an error, so it wrote nothing; otherwise the outcome is unknown.
 */
export async function codexConfigWrite({
  codexHome,
  edits,
  expectedVersion,
  filePath,
  timeoutMs = VERDICT_TIMEOUT_MS,
  spawner,
  env = process.env,
}) {
  try {
    const message = await withCodexAppServer(
      (call) => call("config/batchWrite", { edits, expectedVersion, filePath }),
      { codexHome, timeoutMs, spawner, env },
    );
    if (!message.error) return { ok: true };
    const code = message.error.data?.config_write_error_code;
    return {
      ok: false,
      conflict: code === "configVersionConflict",
      refused: true,
      reason: message.error.message,
    };
  } catch (error) {
    // Codex not found: nothing was sent, so nothing was written.
    return {
      ok: false,
      conflict: false,
      refused: error.source === "absent",
      reason: error.message,
    };
  }
}

function real(p) {
  try {
    return fs.realpathSync(p);
  } catch {
    return p;
  }
}

/**
 * The hooks of one plugin install (and how many are enabled) and which of them Codex does not trust. With
 * `expectedKeys`, also `missing`: expected keys Codex did not list (a partial listing is a failure).
 */
export function pluginHookVerdict(hooks, { pluginId, cacheDir, expectedKeys }) {
  const root = real(cacheDir) + path.sep;
  const own = hooks.filter(
    (h) =>
      h.pluginId === pluginId &&
      typeof h.sourcePath === "string" &&
      real(h.sourcePath).startsWith(root),
  );
  const enabled = own.filter((h) => h.enabled !== false);
  const verdict = {
    listed: own.length,
    enabled: enabled.length,
    // A disabled hook still needs trust: enabling it later must not ask for approval.
    untrusted: own.filter((h) => h.trustStatus !== "trusted").map((h) => h.key),
  };
  if (expectedKeys) {
    const listedKeys = new Set(own.map((h) => h.key));
    verdict.missing = expectedKeys.filter((key) => !listedKeys.has(key));
  }
  return verdict;
}

// Codex keys a plugin hook `<plugin id>:<path in plugin>:<position>` and a hooks.json hook
// `<its source path>:<position>`. The second is rekeyed onto `file`, the path tldr expects, so a
// symlinked CODEX_HOME still matches; plugin keys must match exactly, plugin id included.
const keyedOn = (hook, file) =>
  hook.key.startsWith(`${hook.sourcePath}:`)
    ? `${file}${hook.key.slice(hook.sourcePath.length)}`
    : hook.key;

/** Whether Codex lists every expected hook key of `file` (a plugin's hook file or hooks.json) as trusted. */
export function hookFileTrusted(hooks, file, expectedKeys) {
  const trusted = new Set(
    hooks
      .filter(
        (h) =>
          h.trustStatus === "trusted" &&
          typeof h.sourcePath === "string" &&
          real(h.sourcePath) === real(file),
      )
      .map((h) => keyedOn(h, file)),
  );
  return (
    expectedKeys.length > 0 && expectedKeys.every((key) => trusted.has(key))
  );
}
