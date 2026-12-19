// The frozen tldr-hooks Codex plugin (ac-8v19). Codex pins hook approval to a
// fingerprint of the whole plugin folder, so tldr's hooks live in a folder that
// holds only the hook wiring and is byte-identical across tldr builds. Hook
// commands call the stable launcher ~/.local/bin/tldr-agents instead of the
// per-build ${PLUGIN_ROOT}/bin. Any change here changes the fingerprint and
// asks the user to approve again, so bump the two pins below together; the test
// tests/test_local_codex_hooks_bundle.mjs enforces that.
import fs from "node:fs";
import path from "node:path";

export const HOOKS_PLUGIN_NAME = "tldr-hooks";
export const HOOKS_MARKETPLACE = "tldr-hooks-local";
export const HOOKS_PLUGIN_ID = `${HOOKS_PLUGIN_NAME}@${HOOKS_MARKETPLACE}`;
export const HOOKS_PLUGIN_VERSION = "1.0.0";
export const HOOKS_PLUGIN_FINGERPRINT =
  "sha256:2ba2356d307c92778fbcc6e7ea849f7b1cdaf78fd362a448326e2b35a1e4587e";

const PLUGIN_ROOT_LAUNCHER = '"${PLUGIN_ROOT}/bin/tldr-agents"';
const GUARD_MESSAGE =
  "tldr hook skipped: launcher missing; run npm run local:update";

// A missing or dangling launcher must not fail the host turn: say how to fix
// it on stderr, keep stdout empty, exit 0.
function guardedCommand(command) {
  if (!command.startsWith(PLUGIN_ROOT_LAUNCHER)) {
    throw new Error(`tldr-hooks: unexpected hook command shape: ${command}`);
  }
  const args = command.slice(PLUGIN_ROOT_LAUNCHER.length);
  return (
    'L="$HOME/.local/bin/tldr-agents"; ' +
    `if [ -x "$L" ]; then exec "$L"${args}; fi; ` +
    `echo "${GUARD_MESSAGE}" >&2; exit 0`
  );
}

function bundleFiles(sourceHooksPath) {
  const source = JSON.parse(fs.readFileSync(sourceHooksPath, "utf8"));
  const hooks = {};
  for (const [event, groups] of Object.entries(source.hooks)) {
    hooks[event] = groups.map((group) => ({
      ...group,
      hooks: group.hooks.map((handler) => ({
        ...handler,
        command: guardedCommand(handler.command),
      })),
    }));
  }
  const json = (value) => `${JSON.stringify(value, null, 2)}\n`;
  return {
    "plugins/tldr-hooks/.codex-plugin/plugin.json": json({
      name: HOOKS_PLUGIN_NAME,
      version: HOOKS_PLUGIN_VERSION,
      description:
        "tldr; Codex hooks (frozen; calls ~/.local/bin/tldr-agents).",
      hooks: "./.codex-plugin/hooks/hooks.json",
    }),
    "plugins/tldr-hooks/.codex-plugin/hooks/hooks.json": json({ hooks }),
    ".agents/plugins/marketplace.json": json({
      name: HOOKS_MARKETPLACE,
      plugins: [
        {
          name: HOOKS_PLUGIN_NAME,
          version: HOOKS_PLUGIN_VERSION,
          source: { source: "local", path: `./plugins/${HOOKS_PLUGIN_NAME}` },
          policy: { install: "AVAILABLE", enable: "ON_INSTALL" },
        },
      ],
    }),
  };
}

// The marketplace root is tldr's own dir: a symlink there could point cleanup at anyone's files.
function refuseSymlinkRoot(dir) {
  let stat;
  try {
    stat = fs.lstatSync(dir);
  } catch (error) {
    if (error.code === "ENOENT") return;
    throw error;
  }
  if (!stat.isDirectory())
    throw new Error(
      `refusing to write the tldr-hooks bundle: ${dir} is a symlink or not a directory`,
    );
}

// The text of a regular file, else null (missing, a symlink, a directory).
function regularFileText(file) {
  try {
    return fs.lstatSync(file).isFile() ? fs.readFileSync(file, "utf8") : null;
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

// Every directory that holds a kept file ("a", "a/b" for "a/b/c.json").
const keptDirs = (keep) =>
  new Set(
    [...keep].flatMap((file) =>
      file
        .split("/")
        .slice(0, -1)
        .map((_, i, parts) => parts.slice(0, i + 1).join("/")),
    ),
  );

function readEntries(dir) {
  try {
    return fs.readdirSync(dir, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
}

// Removes everything under `root` (tldr's own marketplace dir) that is not one of `keep`, so a
// stale file can never ride into Codex's cache and break the pin. Returns whether anything went.
function removeExtras(root, keep, { dirs = keptDirs(keep), rel = "" } = {}) {
  let removed = false;
  for (const entry of readEntries(path.join(root, rel))) {
    const child = rel ? `${rel}/${entry.name}` : entry.name;
    if (entry.isDirectory() && dirs.has(child)) {
      removed = removeExtras(root, keep, { dirs, rel: child }) || removed;
    } else if (!keep.has(child)) {
      fs.rmSync(path.join(root, child), { recursive: true, force: true });
      removed = true;
    }
  }
  return removed;
}

// Writes the marketplace dir deterministically from the checked-in hooks.json;
// touches a file only when its bytes differ and removes any other file. Returns { changed }.
export function writeCodexHooksBundle(dir, sourceHooksPath) {
  refuseSymlinkRoot(dir);
  const files = bundleFiles(sourceHooksPath);
  let changed = removeExtras(dir, new Set(Object.keys(files)));
  for (const [relative, contents] of Object.entries(files)) {
    const target = path.join(dir, relative);
    if (regularFileText(target) === contents) continue;
    fs.rmSync(target, { recursive: true, force: true }); // a symlink or wrong-type entry goes
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(target, contents);
    changed = true;
  }
  return { changed };
}

// The seam PR1's signer consumes: which plugin id, where Codex caches it, and
// the fingerprint the cache must have before tldr signs anything for it.
export function codexHooksPluginSeam({ codexHome }) {
  return {
    pluginId: HOOKS_PLUGIN_ID,
    cacheDir: path.join(
      codexHome,
      "plugins",
      "cache",
      HOOKS_MARKETPLACE,
      HOOKS_PLUGIN_NAME,
      HOOKS_PLUGIN_VERSION,
    ),
    fingerprint: HOOKS_PLUGIN_FINGERPRINT,
  };
}
