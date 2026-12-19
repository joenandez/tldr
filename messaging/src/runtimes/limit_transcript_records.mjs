// Did a provider usage limit cut this session off mid-turn? (tldr-7, `recovery limit-ended`)
//
// The provider's own transcript says so: the session's last turn record is the limit stop, with nothing
// from the user or the model after it. Only the transcript tail is read (never the whole file), and the
// line rules are pure so tests drive them with plain strings. Finding the file is daemon/limit_transcript_locator.mjs.
//
// This file is in runtimes/ (the shared leaf, docs/decisions.md §5, import_boundaries.test.mjs) because two
// layers read the same records: the daemon's survey (the stop that earns a note) and the CLI's observation
// (did the session answer after the note). It imports no other source layer.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { LEGACY_RUNTIME_ALIASES } from "./builtins.mjs";

export const TAIL_BYTES = 256 * 1024;
export const canonical = (runtime) =>
  LEGACY_RUNTIME_ALIASES[runtime] ?? runtime;

/** Where each provider keeps its transcripts, by canonical runtime. */
export const transcriptRoots = ({
  env = process.env,
  home = os.homedir(),
} = {}) => ({
  "claude-code": path.join(
    env.CLAUDE_CONFIG_DIR || path.join(home, ".claude"),
    "projects",
  ),
  codex: path.join(env.CODEX_HOME || path.join(home, ".codex"), "sessions"),
});

/** Size and mtime of a transcript: a changed one is a session that moved on since it was read. */
export function transcriptSignature(file, fsApi = fs) {
  const { size, mtimeMs } = fsApi.statSync(file);
  return `${size}:${mtimeMs}`;
}

/** The last `bytes` of a file as whole lines: a read that starts mid-file drops its torn first line. */
export function readTailLines(file, bytes = TAIL_BYTES, fsApi = fs) {
  const fd = fsApi.openSync(file, "r");
  try {
    const { size } = fsApi.fstatSync(fd);
    const start = Math.max(0, size - bytes);
    const buffer = Buffer.alloc(size - start);
    fsApi.readSync(fd, buffer, 0, buffer.length, start);
    const lines = buffer.toString("utf8").split("\n");
    return (start > 0 ? lines.slice(1) : lines).filter(Boolean);
  } finally {
    fsApi.closeSync(fd);
  }
}

// Each rule gets one parsed record and answers: a stop, "moved on", or undefined (bookkeeping: look further back).
const MOVED_ON = Symbol("moved_on");
const RULES = {
  "claude-code": (rec) => {
    if (rec.type !== "user" && rec.type !== "assistant") return undefined;
    const stop =
      rec.type === "assistant" &&
      rec.isApiErrorMessage === true &&
      rec.apiError === "usage_limit_reached";
    return stop ? { at: rec.timestamp, id: rec.uuid } : MOVED_ON;
  },
  codex: (rec) => {
    if (rec.type !== "event_msg") return undefined;
    const payload = rec.payload ?? {};
    if (payload.type === "task_complete")
      return payload.error?.codex_error_info === "usage_limit_exceeded"
        ? { at: rec.timestamp, id: payload.turn_id }
        : MOVED_ON;
    return [
      "task_started",
      "user_message",
      "agent_message",
      "turn_aborted",
    ].includes(payload.type)
      ? MOVED_ON
      : undefined;
  },
};

// A stop needs a time that parses and an id to key its note by.
const validStop = (stop) =>
  Number.isFinite(Date.parse(stop.at)) &&
  typeof stop.id === "string" &&
  stop.id !== ""
    ? stop
    : null;

/** `{at, id}` when the last turn-ending record of these transcript lines is a usage-limit stop, else null. */
export function lastLimitStop(runtime, lines) {
  const rule = RULES[canonical(runtime)];
  if (!rule) return null;
  for (let i = lines.length - 1; i >= 0; i -= 1) {
    let rec;
    try {
      rec = JSON.parse(lines[i]);
    } catch {
      continue; // a torn or blank line is not a record
    }
    const verdict = rule(rec ?? {});
    if (verdict === undefined) continue;
    return verdict === MOVED_ON ? null : validStop(verdict);
  }
  return null;
}

// A record the model produced that is not an error: the session went on after the note.
const ASSISTANT = {
  // Claude writes "<synthetic>" assistant records itself (a stub for an interrupted or refused turn): not an answer.
  "claude-code": (rec) =>
    rec.type === "assistant" &&
    rec.isApiErrorMessage !== true &&
    rec.message?.model !== "<synthetic>",
  codex: (rec) =>
    rec.type === "event_msg" && rec.payload?.type === "agent_message",
};

// Whether a non-error model record is stamped at or after `sinceMs`. Read backwards, and it stops at the first
// record stamped before the note, so a long transcript costs its tail.
function assistantAfter(runtime, lines, sinceMs) {
  const isAssistant = ASSISTANT[canonical(runtime)];
  for (let i = lines.length - 1; i >= 0; i -= 1) {
    let rec = null;
    try {
      rec = JSON.parse(lines[i]);
    } catch {
      continue; // a torn or blank line is not a record
    }
    const at = Date.parse(rec?.timestamp);
    if (at < sinceMs) return false;
    if (isAssistant?.(rec) && at >= sinceMs) return true;
  }
  return false;
}

/**
 * What the transcript lines say about the time after a note (`sinceMs`): `assistant_after` (a non-error model
 * record at or after it) and `limit_after` (the last turn-ending record is a usage-limit stop after it).
 */
export function sinceNote(runtime, lines, sinceMs) {
  const stop = lastLimitStop(runtime, lines);
  return {
    assistant_after: assistantAfter(runtime, lines, sinceMs),
    limit_after: Boolean(stop) && Date.parse(stop.at) > sinceMs,
  };
}
