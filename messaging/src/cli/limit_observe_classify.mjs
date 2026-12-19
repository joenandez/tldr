// `recovery limit-ended --wait`: did a noted session answer? The daemon's `recovery.limit_observed` returns
// durable facts only (no file IO on its loop); this CLI side reads the transcript tail itself and classifies:
//
//   limit_still_active  the transcript ends on a new usage-limit stop after the note: the account still looks limited
//   resumed             a non-error assistant record follows the note. A read note alone is not enough: a launch or
//                       push marks it read before the model runs, and the limit stop can land seconds later
//   not_resumed_yet     anything else; unread, `next_step` puts a rerun first and a by-hand command second; read but
//                       silent, a rerun only (the session took the note, so a by-hand resume could race it)
//   not_resumable       the endpoint is gone or was replaced: nothing to wait for, nothing to resume
//
// The record rules are shared with the daemon (runtimes/limit_transcript_records.mjs, the leaf both layers may
// import: cli/ may not import daemon/). The path comes from the apply's result, so it is checked before it is
// read: absolute, a regular file, and under the runtime's own transcript root after realpath
// (this process's root or the one the daemon reported).

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  TAIL_BYTES,
  canonical,
  readTailLines,
  sinceNote,
  transcriptRoots,
} from "../runtimes/limit_transcript_records.mjs";

const isFsError = (error) => /^E[A-Z0-9]+$/u.test(error?.code ?? "");
const inside = (root, file) => {
  const rel = path.relative(root, file);
  return rel !== "" && rel.split(path.sep)[0] !== ".." && !path.isAbsolute(rel);
};
// A root that does not exist holds nothing.
function realRoot(root, fsApi) {
  try {
    return fsApi.realpathSync(root);
  } catch (error) {
    if (!isFsError(error)) throw error;
    return null;
  }
}

// The real path of a transcript this runtime owns, or why not. The roots are this process's own and the ones the
// apply says the daemon uses (the two can differ: CLAUDE_CONFIG_DIR, CODEX_HOME). An fs error is the caller's.
function checkedPath(file, runtime, io) {
  const name = canonical(runtime);
  const roots = [io.daemonRoots?.[name], transcriptRoots(io)[name]].filter(
    (root) => typeof root === "string" && path.isAbsolute(root),
  );
  if (typeof file !== "string" || !path.isAbsolute(file) || roots.length === 0)
    return { transcript: "invalid_path" };
  const real = io.fsApi.realpathSync(file);
  const ok =
    roots.some((root) => {
      const resolved = realRoot(root, io.fsApi);
      return resolved && inside(resolved, real);
    }) && io.fsApi.statSync(real).isFile();
  return ok ? { real } : { transcript: "invalid_path" };
}

/** What the transcript says about the time after the note: `{transcript, assistant_after, limit_after}`. */
export function transcriptFacts(entry, file, io) {
  try {
    const { real, transcript } = checkedPath(file, entry.runtime, io);
    if (!real) return { transcript };
    const lines = readTailLines(real, TAIL_BYTES, io.fsApi);
    const sinceMs = Date.parse(entry.facts.note_at);
    return {
      transcript: "read",
      ...sinceNote(entry.runtime, lines, sinceMs),
    };
  } catch (error) {
    if (!isFsError(error)) throw error;
    return { transcript: error.code === "ENOENT" ? "not_found" : "unreadable" };
  }
}

const provider = (runtime) =>
  canonical(runtime) === "codex" ? "codex" : "claude";
const rerun = (entry) =>
  `rerun \`tldr-agents recover --provider ${provider(entry.runtime)}\``;

// A replaced endpoint that did not answer has nothing left to wait for.
function classify(facts) {
  if (facts.limit_after) return "limit_still_active";
  if (facts.assistant_after) return "resumed";
  return facts.replaced ? "not_resumable" : "not_resumed_yet";
}

const replacedLine = (facts) =>
  `replaced${facts.replaced_by ? ` by ${facts.replaced_by}` : ""}; nothing to resume`;

function nextStep(entry, klass, byHand) {
  const again = rerun(entry);
  const waitFor = entry.facts.note_read
    ? `${again} in a minute: the session took the note but has not answered yet`
    : `${again} in a minute; resume by hand only if still unread${byHand ? `: ${byHand}` : ""}`;
  return {
    resumed: null,
    limit_still_active: `the account still looks limited: switch it or wait for the reset, then ${again}`,
    not_resumed_yet: waitFor,
    not_resumable: replacedLine(entry.facts),
  }[klass];
}

/**
 * One daemon observation entry plus the transcript the apply named for it: the entry with `class`, the transcript
 * facts merged into `facts`, and `next_step` unless resumed. `io` is `{env, home, fsApi, daemonRoots}` (tests pass temp dirs).
 */
export function observeEntry(entry, file, options = {}) {
  const io = { env: process.env, home: os.homedir(), fsApi: fs, ...options };
  // An endpoint the daemon no longer has: nothing to wait for.
  if (!entry.facts)
    return {
      ...entry,
      class: "not_resumable",
      next_step: "the endpoint is gone; nothing to resume",
    };
  const { by_hand: byHand, ...dbFacts } = entry.facts;
  const withDb = { ...entry, facts: dbFacts };
  const facts = {
    ...dbFacts,
    ...(dbFacts.notes > 0
      ? transcriptFacts(withDb, file, io)
      : { transcript: "no_notes" }),
  };
  const klass = classify(facts);
  const step = nextStep({ ...entry, facts }, klass, byHand);
  return {
    ...entry,
    facts,
    class: klass,
    ...(step ? { next_step: step } : {}),
  };
}
