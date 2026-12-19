// Which cached Codex tldr plugin versions matter to doctor (ac-8vngz): the one
// Codex loads, and any a killed tldr install left immutable.
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { HOOKS_MARKETPLACE, HOOKS_PLUGIN_NAME } from "./codex_hooks_bundle.mjs";

// SemVer precedence as Codex's compare_plugin_versions applies it; a name that
// is not SemVer compares as a plain string. Kept here because messaging/ does
// not import the installer's copy (scripts/lib/local_version.mjs).
const SEMVER =
  /^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/u;
const cmp = (left, right) => (left === right ? 0 : left < right ? -1 : 1);

function compareIdentifierLists(left, right) {
  for (let index = 0; index < Math.min(left.length, right.length); index += 1) {
    const [a, b] = [left[index], right[index]].map((id) =>
      /^\d+$/u.test(id) ? [0, BigInt(id)] : [1, id],
    );
    const delta = cmp(a[0], b[0]) || cmp(a[1], b[1]);
    if (delta !== 0) return delta;
  }
  return cmp(left.length, right.length);
}

export function compareCodexPluginVersions(left, right) {
  const a = SEMVER.exec(left);
  const b = SEMVER.exec(right);
  if (!a || !b) return cmp(left, right);
  const core = compareIdentifierLists(a.slice(1, 4), b.slice(1, 4));
  if (core !== 0 || !a[4] || !b[4]) return core || cmp(!a[4], !b[4]);
  return compareIdentifierLists(a[4].split("."), b[4].split("."));
}

// Codex loads only the highest version dir of each cached plugin ("local"
// wins); a tldr install keeps older versions for sessions still running them
// (ac-8vngz). Picks the active dir from the cache listing, so a broken higher
// version is not hidden by an older one with valid hooks. Keeps the hook files
// (<root>/<version>/<wrapper>/hooks/hooks.json) of active versions only.
function activeCodexVersion(base) {
  let names;
  try {
    names = fs
      .readdirSync(base, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name);
  } catch {
    return null;
  }
  if (names.includes("local")) return "local";
  return names.sort(compareCodexPluginVersions).at(-1) ?? null;
}

export function activeCodexPluginHookFiles(files) {
  const versionDir = (file) => path.dirname(path.dirname(path.dirname(file)));
  return files.filter(
    (file) =>
      path.basename(versionDir(file)) ===
      activeCodexVersion(path.dirname(versionDir(file))),
  );
}

/**
 * The active hook file doctor must judge, as { file }. `state` is Codex's own config for the local
 * plugin ("enabled", "disabled", "absent"). The local tldr plugin, when enabled, is
 * the only candidate: another marketplace's copy never stands in for it, and { missing } names its
 * cache dir when Codex has it enabled but no active hook file exists (ac-8v19).
 */
export function tldrCodexHookFile(configRoot, activeFiles, state) {
  const base = path.join(configRoot, "plugins", "cache", "tldr-local", "tldr");
  const isLocal = (file) => file.startsWith(base + path.sep);
  const local = activeFiles.find(isLocal);
  if (state === "enabled") return local ? { file: local } : { missing: base };
  const others = activeFiles.filter((file) => !isLocal(file));
  // Not configured: a local cache left behind never hides another installed copy.
  return { file: others[0] ?? (state === "absent" ? local : undefined) };
}

/**
 * The tldr hook files doctor must judge, as { files } or { missing }. `states` is Codex's own config
 * for tldr's two local plugins ({ local, hooks }: "enabled" | "disabled" | "absent"). When the frozen
 * tldr-hooks plugin is enabled it owns tldr's hooks: its active file must exist; the main plugin's file
 * is judged too when an older or rolled-back build still ships one. Otherwise the main plugin's rule
 * above applies (ac-8v19).
 */
export function tldrCodexHookFiles(configRoot, activeFiles, states) {
  const hooksBase = path.join(
    configRoot,
    "plugins",
    "cache",
    HOOKS_MARKETPLACE,
    HOOKS_PLUGIN_NAME,
  );
  const isHooks = (file) => file.startsWith(hooksBase + path.sep);
  const rest = activeFiles.filter((file) => !isHooks(file));
  if (states.hooks !== "enabled") {
    const plugin = tldrCodexHookFile(configRoot, rest, states.local);
    return plugin.missing ? plugin : { files: [plugin.file].filter(Boolean) };
  }
  const frozen = activeFiles.find(isHooks);
  if (!frozen) return { missing: hooksBase };
  const local = tldrCodexHookFile(configRoot, rest, states.local);
  return {
    files: [frozen, states.local === "enabled" ? local.file : undefined].filter(
      Boolean,
    ),
  };
}

// Codex plugin cache dirs a killed tldr install left immutable (chflags uchg,
// ac-8vngz): the versions in the tldr-local cache and in any backup Codex made
// of it. Codex still installs and updates, but `codex plugin remove` fails
// until they are cleared.
export function lockedCodexPluginDirs(
  configRoot,
  { run = spawnSync, platform = process.platform } = {},
) {
  const base = path.join(configRoot, "plugins", "cache", "tldr-local");
  const children = (dir) => {
    try {
      return fs.readdirSync(dir).map((name) => path.join(dir, name));
    } catch {
      return [];
    }
  };
  const backups = children(base).filter((dir) =>
    path.basename(dir).startsWith("plugin-backup-"),
  );
  const versions = [base, ...backups]
    .map((dir) => path.join(dir, "tldr"))
    .flatMap(children);
  // chflags -R flags children before their parent, so an interrupted run can
  // leave flagged files under an unflagged version dir: search every path.
  const listing =
    platform === "darwin" && versions.length
      ? run("/usr/bin/find", [base, "-flags", "+uchg", "-print"], {
          encoding: "utf8",
        }).stdout
      : "";
  const flagged = String(listing || "")
    .split("\n")
    .filter(Boolean);
  const dirs = versions.filter((dir) =>
    flagged.some((entry) => entry === dir || entry.startsWith(`${dir}/`)),
  );
  return { base, dirs };
}
