// tldr-27: what a live session is doing, from the memory observations other tools already write, keyed by
// the session id. Backstory first ($BACKSTORY_HOME or ~/.backstory,
// projects/<project>/contexts/<context>/memory/observations/<date>.jsonl), else Subspace memory
// (~/.subspace/<project>/<workspace>/memory/observations/<date>.jsonl). Only today's and yesterday's files
// are read. Memory is decoration: any failure, a missing store, or the time budget leaves a session with no
// memory lines, and the listing never waits past the budget.

import fs from "node:fs";
import path from "node:path";

import { observationDirs } from "./session_memory_stores.mjs";
import { oneLine } from "./session_request.mjs";

const MAX_FILE_BYTES = 8 * 1024 * 1024;
export const NOTE_MAX = 140;
const SESSION_ID_RE = /"sessionId"\s*:\s*"([^"]+)"/g;

// Observation files are named by UTC day: today's and yesterday's cover a session active in the last day.
const dayKeys = (now) =>
  [now, now - 24 * 60 * 60 * 1000].map((ms) =>
    new Date(ms).toISOString().slice(0, 10),
  );

// Only a regular file within the size cap: a FIFO or device (even behind a symlink) would block the read.
const readText = (file) => {
  try {
    const stat = fs.statSync(file);
    return stat.isFile() && stat.size <= MAX_FILE_BYTES
      ? fs.readFileSync(file, "utf8")
      : null;
  } catch {
    return null;
  }
};

const parse = (line) => {
  try {
    return JSON.parse(line);
  } catch {
    return null; // A torn line is skipped.
  }
};

const isObservation = (row) =>
  typeof row?.actionStatus === "string" || typeof row?.feedUpdate === "string";

const timeOf = (row) => {
  const ms = Date.parse(row?.timestamp ?? "");
  return Number.isFinite(ms) ? ms : -Infinity;
};

// Keeps what memoryLines needs, whatever else is newer: each session's newest observation and its two newest
// observations with an action (feed-only rows must never push the latest action out).
function remember(found, id, row) {
  const rows = [...(found.get(id) ?? []), row].sort(
    (a, b) => timeOf(b) - timeOf(a),
  );
  const acting = rows
    .filter((entry) => clean(entry.actionStatus) !== null)
    .slice(0, 2);
  found.set(id, [...new Set([rows[0], ...acting])]);
}

// One file's wanted observations into `found`, checking the deadline per line; true when the budget ran out.
function takeLines(text, { wanted, deadline, found }) {
  for (const line of text.split("\n")) {
    if (Date.now() > deadline) return true;
    // Cheap prefilter on any sessionId in the line; the parsed top-level sessionId is the key that counts.
    const mentioned = [...line.matchAll(SESSION_ID_RE)].some(([, id]) =>
      wanted.has(id),
    );
    const row = mentioned ? parse(line) : null;
    if (isObservation(row) && wanted.has(row.sessionId))
      remember(found, row.sessionId, row);
  }
  return false;
}

// Reads files in order until the deadline: a huge file cannot hold the list past its budget.
function scan(files, wanted, deadline) {
  const found = new Map();
  for (const file of files) {
    const text = Date.now() > deadline ? null : readText(file);
    if (text === null && Date.now() > deadline)
      return { found, timedOut: true };
    if (text !== null && takeLines(text, { wanted, deadline, found }))
      return { found, timedOut: true };
  }
  return { found, timedOut: false };
}

const clean = (text) =>
  typeof text === "string" && text.trim().length > 0 ? text.trim() : null;

// Now: the newest actionStatus. Note: the newest feedUpdate when it is short, else the action before Now.
export function memoryLines(observations) {
  const rows = [...observations].sort((a, b) => timeOf(b) - timeOf(a));
  const acting = rows.findIndex((row) => clean(row.actionStatus) !== null);
  const now = clean(rows[acting]?.actionStatus);
  const feed = clean(rows[0]?.feedUpdate);
  const previous = rows
    .slice(acting + 1)
    .find((row) => clean(row.actionStatus) !== null);
  const note =
    feed !== null && feed.length <= NOTE_MAX
      ? feed
      : clean(previous?.actionStatus);
  if (now === null && note === null) return null;
  // JSON and text both carry these: one line each, bounded.
  const bound = (text) => (text === null ? null : oneLine(text, NOTE_MAX));
  const at = timeOf(rows[0]);
  return {
    now: bound(now),
    note: bound(note),
    at: Number.isFinite(at) ? new Date(at).toISOString() : null,
  };
}

// One store's memory lines for the wanted sessions it has observations for.
function fromSource(source, wanted, { env, now, deadline, cwd }) {
  const days = dayKeys(now);
  const files = observationDirs(source, env, { cwd, days }).flatMap((dir) =>
    days.map((day) => path.join(dir, `${day}.jsonl`)),
  );
  const scanned = scan(files, wanted, deadline);
  const lines = [...scanned.found]
    .map(([id, observations]) => [id, memoryLines(observations)])
    .filter(([, found]) => found !== null);
  return { lines, files: files.length, timedOut: scanned.timedOut };
}

// Backstory, else Subspace: Subspace is read only for a home Backstory does not capture (its walk of every
// workspace costs the whole budget, and Backstory replaced it). A store whose read ran out of time contributes
// nothing: a partial read can show older work as current.
function collect(wanted, context) {
  const result = new Map();
  const counts = {};
  let timedOut = false;
  for (const source of ["backstory", "subspace"]) {
    if (wanted.size === 0 || timedOut || counts.backstory?.files > 0) break;
    const read = fromSource(source, wanted, context);
    timedOut = read.timedOut || Date.now() > context.deadline;
    counts[source] = {
      files: read.files,
      sessions: read.lines.length,
      timed_out: timedOut,
    };
    if (timedOut) break;
    for (const [id, found] of read.lines) {
      result.set(id, { ...found, source });
      wanted.delete(id);
    }
  }
  return { result, counts, timedOut };
}

/**
 * The memory lines for each wanted session id with an observation today or yesterday, as [id, {now, note, at,
 * source}] entries, reading until `deadline`; `cwd` narrows the stores to that agent home. Synchronous:
 * readSessionMemory runs it in a child process it can kill.
 */
export function collectSessionMemory(sessionIds, { env, now, deadline, cwd }) {
  const wanted = new Set(
    sessionIds.filter((id) => typeof id === "string" && id.length > 0),
  );
  const { result, counts, timedOut } = collect(wanted, {
    env,
    now,
    deadline,
    cwd,
  });
  return { entries: [...result], counts, timedOut };
}
