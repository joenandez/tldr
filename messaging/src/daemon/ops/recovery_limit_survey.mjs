// tldr-7 `recovery limit-ended`, phase 1: the read-only survey (no transaction, so fs reads happen here).
// Every candidate endpoint is probed (its open work and its transcript's last limit stop), the limit
// episode is fixed from those stops and tldr's own refusal records, then each probe becomes a verdict.

import { randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";

import { heldWork, recoverKey } from "../limit_note.mjs";
import {
  isSafeStopId,
  lastLimitStop,
  readTailLines,
  transcriptLocator,
  transcriptSignature,
} from "../limit_stop_transcript.mjs";
import { candidateEndpoints } from "./recovery_limit_candidates.mjs";
import { episode, episodeOf, widened } from "./recovery_limit_episode.mjs";
import { ownerOf, resumeCommand } from "./recovery_limit_resume_command.mjs";

export { RUNTIMES } from "./recovery_limit_candidates.mjs";

export const identityOf = (endpoint) => ({
  endpoint_id: endpoint.id,
  runtime: endpoint.runtime,
  session_id: endpoint.provider_session_id,
  cwd: endpoint.authority_reference,
  launch_mode: endpoint.launch_mode,
});
const NEXT_STEP_REASONS = ["interactive_session"];
// A skip that needs the user to act also carries the state and owner facts and the command to run.
function advice(endpoint, reason, extra) {
  if (!NEXT_STEP_REASONS.includes(reason)) return {};
  const owner = extra.owner ?? ownerOf(endpoint);
  const step = resumeCommand(endpoint, owner);
  return {
    state: extra.state ?? endpoint.state,
    owner,
    ...(step ? { next_step: `resume it where you work, or: ${step}` } : {}),
  };
}
// A skip that is not news: listed apart and not counted as skipped.
export const quietSkip = (endpoint, reason) =>
  skipped(endpoint, reason, { quiet: true });
export const skipped = (endpoint, reason, extra = {}) => ({
  kind: "skipped",
  ...identityOf(endpoint),
  reason,
  ...advice(endpoint, reason, extra),
  ...extra,
});

export const hasActiveRequest = (db, endpointId) =>
  Boolean(
    db
      .prepare(
        "SELECT 1 FROM resume_requests WHERE endpoint_id = ? AND state IN ('pending', 'claimed') LIMIT 1",
      )
      .get(endpointId),
  );

export const noteTaken = (db, work, stopId) =>
  Boolean(
    db
      .prepare(
        "SELECT 1 FROM messages WHERE app_id = ? AND idempotency_key = ?",
      )
      .get(work.opening.app_id, recoverKey(work.node.id, stopId)),
  );

// What the survey reads: a session that holds open work and is still the holder. A replaced one is not looked at;
// one with no open work holds nothing a note could carry, so its transcript is not read at all. An interactive
// session is read first: the user types into it, so it is only listed (never noted) when it ended on a limit stop
// (verdictOf); a non_interactive one gets the note, and whether it resumed is observed afterwards
// (recovery_limit_observe.mjs). A request in flight is judged after the read, so a rerun can still replay.
// The limit stop at the end of one transcript (with the file's signature as read), or why there is none.
function stopFromFile(endpoint, file, io) {
  const signature = transcriptSignature(file, io.fsApi);
  const stop = lastLimitStop(
    endpoint.runtime,
    readTailLines(file, undefined, io.fsApi),
  );
  // The stop id goes into the note's idempotency key: only a plain id of bounded length may.
  if (stop && !isSafeStopId(stop.id)) return { reason: "bad_stop_id" };
  return stop ? { stop, file, signature } : { reason: "not_limit_stopped" };
}

// The limit stop at the end of the endpoint's transcript, or why there is none. A transcript that vanishes or
// cannot be opened (an fs error: ENOENT, EACCES, ENOTDIR...) skips this endpoint only; any other error is a bug
// and throws.
function stopOf(endpoint, { io, deep, shallow }) {
  try {
    const file = io.locator.find(
      endpoint.runtime,
      endpoint.provider_session_id,
      { cwd: endpoint.authority_reference, deep, shallow },
    );
    return file
      ? stopFromFile(endpoint, file, io)
      : { reason: "no_transcript" };
  } catch (error) {
    if (!/^E[A-Z0-9]+$/u.test(error?.code ?? "")) throw error;
    return { reason: "transcript_unreadable" };
  }
}

// `shallow` is the cheap first look (a direct path, Codex's recent days): no directory walk.
function probe(context, endpoint, { io, shallow = false }) {
  const work = endpoint.has_open_node ? heldWork(context.db, endpoint.id) : [];
  if (work.length === 0) return { endpoint, work, reason: "no_open_work" };
  if (endpoint.replaced) return { endpoint, work, reason: "replaced" };
  return {
    endpoint,
    work,
    ...stopOf(endpoint, { io, deep: !shallow, shallow }),
  };
}

// Survey verdict for a session with open work whose transcript ends on a limit stop inside the episode.
function stopVerdict(db, probed) {
  const { endpoint, work, stop } = probed;
  const fresh = work.filter((item) => !noteTaken(db, item, stop.id));
  // The note exists: replayed (a rerun re-observes it, even with a resume request still in flight).
  if (fresh.length === 0)
    return {
      kind: "replay",
      endpoint,
      stop,
      file: probed.file,
      nodeIds: work.map((i) => i.node.id),
    };
  if (endpoint.in_flight)
    return skipped(endpoint, "active_resume_request", { stop_at: stop.at });
  return {
    kind: "resume",
    endpoint,
    stop,
    nodeIds: fresh.map((i) => i.node.id),
    file: probed.file,
    signature: probed.signature,
  };
}

// An endpoint with no limit stop in this episode: nothing to do. Quiet when it holds no work, or is interactive
// and healthy; a session with work that could not be read, was replaced or has a request in flight is told.
function notStopped(endpoint, { work, reason, stop }) {
  const extra = stop ? { stop_at: stop.at } : {};
  if (work.length === 0) return quietSkip(endpoint, "no_open_work");
  const interactive = endpoint.launch_mode === "interactive";
  if (interactive && reason !== "replaced")
    return quietSkip(endpoint, "interactive_not_limit_stopped");
  const inFlight = endpoint.in_flight && reason !== "replaced";
  return skipped(endpoint, inFlight ? "active_resume_request" : reason, extra);
}

// One endpoint's verdict (read-only): resume (to be written), replay, or skipped.
function verdictOf(db, probed, episodeNow) {
  const { endpoint, work, stop } = probed;
  const before = stop && Date.parse(stop.at) < episodeNow.startMs;
  if (!stop || before)
    return notStopped(endpoint, {
      work,
      reason: before ? "stop_before_episode" : probed.reason,
      stop,
    });
  // The user types into an interactive session: a note would land mid-keystroke, so it is listed with the
  // command that reopens it (none while a resume launch is in flight), and only because a limit stop cut it off.
  if (endpoint.launch_mode === "interactive")
    return skipped(endpoint, "interactive_session", { stop_at: stop.at });
  return stopVerdict(db, probed);
}

// One slice of the survey is at most this many endpoints and about this much time, so one op call never holds the
// daemon for long; the CLI asks again with the cursor until the scan is done. `context.limitBatch` is the test seam.
const BATCH_MAX = 200;
const BATCH_BUDGET_MS = 50;
const RUN_TTL_MS = 120_000;

// The transcript locator indexes directories the first time a session is not found at its direct path: that
// index is kept for the batches of one run (a new run starts a new one, so a rerun sees new files).
const locators = new WeakMap();
function locatorFor(context, { roots, fsApi }, run) {
  const hit = locators.get(context);
  if (
    hit?.run === run &&
    hit.fsApi === fsApi &&
    Date.now() - hit.at < RUN_TTL_MS
  )
    return hit.locator;
  const locator = transcriptLocator({ ...roots, fsApi });
  locators.set(context, { run, fsApi, at: Date.now(), locator });
  return locator;
}

// The episode of a run, fixed by its first call: the record-based start, widened by the stops of the sessions that
// hold open work. Every later batch is judged against the same window.
function firstEpisode(context, args, { io, roots }) {
  const base = episodeOf(context.db, Date.now());
  const holders = candidateEndpoints(context.db, {
    runtime: args.runtime,
    sinceIso: base.start,
    roots,
    onlyOpen: true,
  });
  // The window is fixed from a cheap look at the sessions that hold work (no directory walk in this call: the walks
  // happen in the slices, which keep the index for the rest of the run); a session found only by a walk widens nothing.
  const probed = new Map(
    holders.map((e) => [e.id, probe(context, e, { io, shallow: true })]),
  );
  return {
    found: widened(base, [...probed.values()]),
    since: base.start,
    probed,
  };
}

const cursorEpisode = (cursor) =>
  episode(Date.parse(cursor.start), cursor.source);

// Probes the endpoints of a slice until the time budget is spent. Time spent fixing the window counts: the first
// call may take no endpoint (a later call always takes one, so the run moves on).
function probeSlice(context, slice, { first, io, clock }) {
  const { budgetMs = BATCH_BUDGET_MS } = context.limitBatch ?? {};
  const probes = [];
  for (const endpoint of slice) {
    if (clock.elapsed() >= budgetMs && (first || probes.length > 0)) break;
    const seen = first?.probed.get(endpoint.id);
    probes.push(
      seen && seen.reason !== "no_transcript"
        ? seen
        : probe(context, endpoint, { io }),
    );
  }
  return probes;
}

/**
 * One slice of the survey, read-only: the verdicts of the next endpoints after `args.cursor`, and `next`, the
 * cursor for the following slice (null when the scan is done). The first call (no cursor) fixes the episode.
 */
export function surveyAll(context, args) {
  const roots = context.limitTranscript ?? {
    env: process.env,
    home: os.homedir(),
  };
  const fsApi = roots.fsApi ?? fs;
  const { cursor } = args;
  const now = (context.limitBatch ?? {}).clock ?? (() => performance.now());
  const began = now();
  const clock = { elapsed: () => now() - began };
  const run = cursor?.run ?? randomUUID();
  const io = { locator: locatorFor(context, { roots, fsApi }, run), fsApi };
  const first = cursor ? null : firstEpisode(context, args, { io, roots });
  const found = first?.found ?? cursorEpisode(cursor);
  const since = first?.since ?? cursor.since;
  const max = (context.limitBatch ?? {}).max ?? BATCH_MAX;
  const slice = candidateEndpoints(context.db, {
    runtime: args.runtime,
    sinceIso: since,
    roots,
    after: cursor?.after,
    limit: max,
  });
  const probes = probeSlice(context, slice, { first, io, clock });
  const more = probes.length < slice.length || slice.length === max;
  const after = probes.at(-1)?.endpoint.id ?? cursor?.after ?? "";
  return {
    episode: found,
    verdicts: probes.map((p) => verdictOf(context.db, p, found)),
    scanned: probes.length,
    next: more
      ? { after, run, since, start: found.start, source: found.source }
      : null,
    roots,
    fsApi,
  };
}

/** Right before the write transaction: a transcript that changed since its survey read is skipped. */
export function unchangedOnly(verdicts, fsApi) {
  const same = (v) => {
    try {
      return transcriptSignature(v.file, fsApi) === v.signature;
    } catch {
      return false;
    }
  };
  return verdicts.map((v) =>
    v.kind !== "resume" || same(v)
      ? v
      : skipped(v.endpoint, "transcript_changed", { stop_at: v.stop.at }),
  );
}
