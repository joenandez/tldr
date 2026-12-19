// Finds a provider session's transcript file (tldr-7, `recovery limit-ended`). The fs lookups are thin and take
// `env` and `home`, so tests use temp dirs.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { LEGACY_RUNTIME_ALIASES } from "../runtimes/builtins.mjs";
import { transcriptRoots } from "../runtimes/limit_transcript_records.mjs";

const CODEX_DAY_DIRS = 8;
const canonical = (runtime) => LEGACY_RUNTIME_ALIASES[runtime] ?? runtime;
// A provider session id is a uuid or thread id; anything with a separator is not one.
const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]*$/u;
const MAX_STOP_ID_LENGTH = 128;
/** A transcript's own stop id may go into an idempotency key: a plain id of bounded length. */
export const isSafeStopId = (id) =>
  typeof id === "string" && id.length <= MAX_STOP_ID_LENGTH && SAFE_ID.test(id);

// Claude names a project dir after the session's cwd with every non-alphanumeric character as "-".
export const encodeCwd = (cwd) => cwd.replace(/[^A-Za-z0-9]/gu, "-");

const listDirs = (fsApi, parent) => {
  try {
    return fsApi
      .readdirSync(parent, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name)
      .sort();
  } catch {
    return [];
  }
};
const listNames = (fsApi, dir) => {
  try {
    return fsApi.readdirSync(dir);
  } catch {
    return []; // an unreadable dir has no findable session
  }
};

// Claude: the cwd-encoded dir first (one stat); else an index of every project dir, built once.
function claudeFinder(fsApi, root) {
  let index = null; // session id -> path
  const build = () => {
    index = new Map();
    for (const project of listDirs(fsApi, root))
      for (const name of listNames(fsApi, path.join(root, project)))
        if (name.endsWith(".jsonl") && !index.has(name.slice(0, -6)))
          index.set(name.slice(0, -6), path.join(root, project, name));
  };
  return (sessionId, { cwd, shallow } = {}) => {
    const direct =
      typeof cwd === "string" && cwd !== ""
        ? path.join(root, encodeCwd(cwd), `${sessionId}.jsonl`)
        : null;
    if (direct && fsApi.existsSync(direct)) return direct;
    if (shallow) return null; // no directory walk: the caller asks again, fully, when it must
    if (!index) build();
    return index.get(sessionId) ?? null;
  };
}

// Codex: the rollouts of the last 8 day dirs, listed once.
function codexFinder(fsApi, root) {
  let files = null; // [{name, file}], newest day first
  const build = () => {
    const days = listDirs(fsApi, root).flatMap((year) =>
      listDirs(fsApi, path.join(root, year)).flatMap((month) =>
        listDirs(fsApi, path.join(root, year, month)).map((day) =>
          path.join(root, year, month, day),
        ),
      ),
    );
    files = days
      .sort()
      .slice(-CODEX_DAY_DIRS)
      .reverse()
      .flatMap((day) =>
        listNames(fsApi, day)
          .filter((name) => name.startsWith("rollout-"))
          .map((name) => ({ name, file: path.join(day, name) })),
      );
  };
  // The whole tree, for a session whose rollout is older than 8 days: walked at most once per locator.
  let deepFiles = null;
  const walk = (dir) => {
    let entries = [];
    try {
      entries = fsApi.readdirSync(dir, { withFileTypes: true });
    } catch {
      // an unreadable dir has no findable session
    }
    return entries.flatMap((entry) => {
      const file = path.join(dir, entry.name);
      if (entry.isDirectory()) return walk(file);
      return entry.name.startsWith("rollout-")
        ? [{ name: entry.name, file }]
        : [];
    });
  };
  const named = (list, threadId) =>
    list.find(({ name }) => name.endsWith(`-${threadId}.jsonl`))?.file ?? null;
  return (threadId, { deep = false } = {}) => {
    if (!files) build();
    const recent = named(files, threadId);
    if (recent || !deep) return recent;
    deepFiles ??= walk(root);
    return named(deepFiles, threadId);
  };
}

/**
 * Finds transcripts for many sessions of one run. The cheap path is one stat in the cwd-encoded dir (Claude);
 * the fallbacks, a Claude index of every project dir and Codex's last 8 day dirs, are each read at most once
 * per locator, so a scan of thousands of endpoints costs one directory walk, not one per endpoint.
 * `fsApi` is injectable so tests can count calls.
 */
export function transcriptLocator({
  env = process.env,
  home = os.homedir(),
  fsApi = fs,
} = {}) {
  const roots = transcriptRoots({ env, home });
  const claude = claudeFinder(fsApi, roots["claude-code"]);
  const codex = codexFinder(fsApi, roots.codex);
  const finders = { "claude-code": claude, codex };
  return {
    /** The transcript file of one provider session (`where.cwd` speeds up Claude, `where.deep` searches all of Codex's sessions, `where.shallow` skips Claude's directory index), or null. */
    find(runtime, sessionId, where = {}) {
      const find = finders[canonical(runtime)];
      const valid = typeof sessionId === "string" && SAFE_ID.test(sessionId);
      return find && valid ? find(sessionId, where) : null;
    },
  };
}

/** The transcript file of one provider session, or null. One-off lookups; a scan uses `transcriptLocator`. */
export function findTranscript(
  runtime,
  sessionId,
  { env = process.env, home = os.homedir() } = {},
) {
  return transcriptLocator({ env, home }).find(runtime, sessionId);
}
