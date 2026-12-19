// tldr-7 `recovery limit-ended`: after a provider usage limit (or an account switch) one admin call
// brings back what the limit stopped on the daemon's side: (1) wakes held or failed for the limit (the
// `recovery rewake` logic, optionally for one runtime) and (2) sessions the limit cut off mid-turn that
// still hold open tldr work, each given one note. Held Helm runs are Helm's own (`tasks release-held`);
// the front door runs both.
//
// A session is noted only when ALL hold: it holds open work (custody, `heldWork`: a replaced session
// holds none), it has no pending or claimed resume request, and its transcript's last turn is a limit
// stop inside the current limit episode. A session with no open work is counted (`no_open_work`), not read.
//
// The episode comes from tldr's own limit records (claims.limit_refused_at), so no --since is needed:
// it starts 1 h before the first refusal among those within 24 h of the newest one (an interactive or Helm
// session can hit the limit before tldr's first refusal), or at the earliest transcript stop within 24 h of the
// newest stop seen if that is earlier; with no record in the last 7 days it is the last 24 h.
// Times are full ISO strings with a 'T', compared as numbers, never through SQLite datetime().
//
// Sliced: one call judges a bounded run of endpoints and returns `next`, a cursor the CLI sends back until it is
// null (cli/limit_ended_batches.mjs). The first call fixes the episode and runs the rewake; later calls reuse both.
//
// Two phases per slice. A read-only survey (recovery_limit_survey.mjs) computes every verdict, transcript reads
// included, with no transaction open; each transcript is stat-ed again right before the write phase.
// Then one transaction runs the rewake and, per session to note, re-checks custody and the active resume
// request and writes one note per held node through the shared writer. It judges no wake route and never
// writes endpoints.state: whether the session resumed is OBSERVED afterwards, by `recovery.limit_observed`
// (recovery_limit_observe.mjs), which the CLI polls. A rerun writes nothing new: its entries list the notes
// that exist, so it observes them again. A dry run is the same apply inside a transaction that always rolls
// back: it lists the notes it would write, with no wake claim.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { withTransaction } from "../db.mjs";
import {
  announceNotes,
  heldWork,
  recoverKey,
  recoverNote,
} from "../limit_note.mjs";
import { transcriptRoots } from "../../runtimes/limit_transcript_records.mjs";
import { rewake } from "./channel_reply_mirror.mjs";
import { observeWaitMs } from "./recovery_limit_observe.mjs";
import {
  RUNTIMES,
  hasActiveRequest,
  identityOf,
  noteTaken,
  skipped,
  surveyAll,
  unchangedOnly,
} from "./recovery_limit_survey.mjs";

function parsePayload(payload) {
  if (
    !payload ||
    typeof payload !== "object" ||
    Array.isArray(payload) ||
    Object.keys(payload).some(
      (key) => !["dry_run", "runtime", "cursor"].includes(key),
    )
  )
    throw new TightbeamError(
      "malformed_request",
      "recovery.limit_ended accepts only dry_run, runtime and cursor",
      { field: "payload" },
    );
  if (typeof payload.dry_run !== "boolean")
    throw new TightbeamError(
      "malformed_request",
      "dry_run is required and must be a boolean",
      { field: "dry_run" },
    );
  const { runtime } = payload;
  if (runtime !== undefined && !RUNTIMES.includes(runtime))
    throw new TightbeamError(
      "malformed_request",
      `runtime must be one of ${RUNTIMES.join(", ")}`,
      { field: "runtime" },
    );
  return {
    dryRun: payload.dry_run,
    runtime,
    cursor: parseCursor(payload.cursor),
  };
}

// The cursor an earlier slice returned (`next`), echoed back by the CLI: where to go on, and the run's one window.
const isIso = (v) => typeof v === "string" && Number.isFinite(Date.parse(v));
const isText = (v) => typeof v === "string" && v.length > 0 && v.length <= 256;
function parseCursor(cursor) {
  if (cursor === undefined) return null;
  const ok = [
    cursor !== null && typeof cursor === "object" && !Array.isArray(cursor),
    Object.keys(cursor ?? {})
      .sort()
      .join() === "after,run,since,source,start",
    typeof cursor?.after === "string" &&
      cursor.after.length <= 256 &&
      isText(cursor?.run),
    isIso(cursor?.since) && isIso(cursor?.start),
    ["default_24h", "limit_records", "transcript_stop"].includes(
      cursor?.source,
    ),
  ].every(Boolean);
  if (!ok)
    throw new TightbeamError(
      "malformed_request",
      "cursor is not one this op returned",
      {
        field: "cursor",
      },
    );
  return cursor;
}

// Inside the transaction: what still blocks one plan (custody moved, the note exists, a request is active), or the
// nodes to write. A note that exists is replayed whatever the request does: a rerun re-observes it.
function writeCheck(db, plan) {
  const { endpoint, stop, nodeIds } = plan;
  const held = heldWork(db, endpoint.id).filter((item) =>
    nodeIds.includes(item.node.id),
  );
  if (held.length === 0) return { reason: "custody_changed" };
  const fresh = held.filter((item) => !noteTaken(db, item, stop.id));
  if (fresh.length === 0) return { reason: "replayed" };
  return hasActiveRequest(db, endpoint.id)
    ? { reason: "active_resume_request" }
    : { fresh };
}

// `file` is the transcript the survey read: the CLI observes the session through it (it validates the path).
const noted = (endpoint, stop, { ids, written, file, replayed = false }) => ({
  kind: "noted",
  ...identityOf(endpoint),
  stop_at: stop.at,
  transcript: file,
  ...(replayed ? { replayed: true } : {}),
  notes: ids.map((node_id, i) => ({
    node_id,
    message_id: written[i]?.messageId ?? null,
  })),
  written: replayed ? [] : written,
});

// A rerun's notes already exist: nothing is written; the entry names them so the CLI observes them again.
function replayOne(context, plan) {
  const { db } = context;
  const { endpoint, stop } = plan;
  const held = heldWork(db, endpoint.id).filter((item) =>
    plan.nodeIds.includes(item.node.id),
  );
  if (held.length === 0)
    return skipped(endpoint, "custody_changed", { stop_at: stop.at });
  const found = held.map((item) => ({
    id: item.node.id,
    messageId:
      db
        .prepare(
          `SELECT m.id FROM messages m JOIN deliveries d ON d.message_id = m.id AND d.endpoint_id = ?
            WHERE m.app_id = ? AND m.idempotency_key = ? LIMIT 1`,
        )
        .get(
          endpoint.id,
          item.opening.app_id,
          recoverKey(item.node.id, stop.id),
        )?.id ?? null,
  }));
  return noted(endpoint, stop, {
    ids: found.map((n) => n.id),
    written: found.map((n) => ({ messageId: n.messageId })),
    file: plan.file,
    replayed: true,
  });
}

const hasDelivery = (db, messageId, endpointId) =>
  Boolean(
    messageId &&
      db
        .prepare(
          "SELECT 1 FROM deliveries WHERE message_id = ? AND endpoint_id = ? AND state != 'failed'",
        )
        .get(messageId, endpointId),
  );

// Writes the notes of one plan inside a savepoint. A note nobody can receive (an endpoint that closed since the
// survey) is no note: this session alone is undone.
function writeFresh(context, plan, { fresh, writer }) {
  const { db } = context;
  const { endpoint, stop } = plan;
  db.exec("SAVEPOINT limit_note");
  const written = fresh.map((item) =>
    recoverNote(writer, item, { endpointId: endpoint.id, stopId: stop.id }),
  );
  const received = written.every((note) =>
    hasDelivery(db, note?.messageId, endpoint.id),
  );
  if (!received) db.exec("ROLLBACK TO limit_note");
  db.exec("RELEASE limit_note");
  return received
    ? noted(endpoint, stop, {
        ids: fresh.map((item) => item.node.id),
        written,
        file: plan.file,
      })
    : skipped(endpoint, "no_delivery", { stop_at: stop.at });
}

// Inside the transaction: re-check custody and the active request, then write the notes of one plan.
// `writer` is the context the note is written with: the real one, or (a dry run) one that touches no file.
function writeNotes(context, plan, writer) {
  const { reason, fresh } = writeCheck(context.db, plan);
  if (reason === "replayed") return replayOne(context, plan);
  return reason
    ? skipped(plan.endpoint, reason, { stop_at: plan.stop.at })
    : writeFresh(context, plan, { fresh, writer });
}

// Skips of endpoints that hold nothing: listed in `skipped` with a reason, counted apart.
const isQuiet = (entry) => entry.quiet === true;

function logDecision(context, entry, dryRun) {
  if (isQuiet(entry)) return;
  context.logger?.info?.({
    event: "recovery.limit_ended.decision",
    params: {
      endpoint_id: entry.endpoint_id,
      runtime: entry.runtime,
      dry_run: dryRun,
    },
    result: {
      decision: entry.kind,
      reason: entry.reason ?? null,
      state: entry.state ?? null,
    },
    status: "ok",
  });
}

// Phase 2 (one transaction): rewake, then the notes, each after its re-check.
function applyOne(context, v, writer) {
  if (v.kind === "resume") return writeNotes(context, v, writer);
  return v.kind === "replay" ? replayOne(context, v) : v;
}

function applyAll(context, args, verdicts) {
  // A dry run writes the same rows, but no file and no log line: it is rolled back, never announced.
  const writer = args.dryRun
    ? { ...context, stateRoot: null, logger: undefined }
    : context;
  // A real run rewakes once, in the first slice (its fresh resume requests make later slices skip those
  // endpoints as in flight). A dry run rolls back, so every slice rewakes inside its own rollback, or a later
  // slice would list notes the real run skips; only the first slice reports it.
  const rewoken =
    args.cursor && !args.dryRun
      ? null
      : rewake(context.db, {
          dryRun: false,
          runtime: args.runtime,
          logger: writer.logger,
        });
  const reported = args.cursor ? null : rewoken;
  return {
    rewoken:
      reported && args.dryRun ? { ...reported, dry_run: true } : reported,
    entries: verdicts.map((v) => applyOne(context, v, writer)),
  };
}

// Carries a dry run's result out of the transaction that rolls it back.
class RolledBack {
  constructor(result) {
    this.result = result;
  }
}

function outcomeOf(context, args, found) {
  const checked = unchangedOnly(found.verdicts, found.fsApi);
  const apply = () => applyAll(context, args, checked);
  if (!args.dryRun) return withTransaction(context.db, apply);
  try {
    withTransaction(context.db, () => {
      throw new RolledBack(apply());
    });
  } catch (error) {
    if (error instanceof RolledBack) return error.result;
    throw error;
  }
  throw new Error("a dry run must roll back");
}

// Message ids of a rolled-back dry run name nothing.
const noIds = (entry) =>
  entry.notes
    ? { ...entry, notes: entry.notes.map((n) => ({ ...n, message_id: null })) }
    : entry;

function limitEnded(context, args) {
  const found = surveyAll(context, args);
  const { episode, scanned, roots, next } = found;
  const done = outcomeOf(context, args, found);
  const report = { noted: [], skipped: [] };
  const live = [];
  for (const entry of done.entries) {
    const { kind, written, ...rest } = entry;
    if (!args.dryRun) live.push(...(written ?? []));
    report[kind].push(args.dryRun ? noIds(rest) : rest);
    logDecision(context, entry, args.dryRun);
  }
  return { rewoken: done.rewoken, report, live, episode, scanned, roots, next };
}

export const recoveryLimitEndedOp = {
  name: "recovery.limit_ended",
  allowedScopes: ["admin"],
  permission: null,
  handler(context, payload) {
    const args = parsePayload(payload);
    const params = { dry_run: args.dryRun, runtime: args.runtime ?? null };
    const startedAt = Date.now();
    try {
      const { rewoken, report, live, episode, scanned, roots, next } =
        limitEnded(context, args);
      announceNotes(context, live);
      const result = {
        dry_run: args.dryRun,
        runtime: args.runtime ?? null,
        episode: { start: episode.start, source: episode.source },
        ...(rewoken ? { rewake: rewoken } : {}),
        ...report,
        // The cursor for the next slice, or null when the scan is done: the CLI asks until it is null.
        next,
        // Where this daemon keeps transcripts: the CLI may see other env, and checks a path against these too.
        transcript_roots: transcriptRoots(roots),
        // How long the CLI waits for the notes to be taken (the resumer's own spawn window plus a margin).
        observe_wait_ms: observeWaitMs(),
        counts: {
          rewoken: rewoken?.counts.rewoken ?? 0,
          noted: report.noted.length,
          skipped: report.skipped.filter((e) => !isQuiet(e)).length,
          no_open_work: report.skipped.filter(isQuiet).length,
        },
      };
      const scan = { endpoints_scanned: scanned, episode_start: episode.start };
      context.logger?.info?.({
        event: "recovery.limit_ended",
        params,
        result: { ...result.counts, ...scan },
        latency: Date.now() - startedAt,
        status: "ok",
      });
      return { result };
    } catch (error) {
      context.logger?.error?.({
        event: "recovery.limit_ended",
        params,
        error: { message: error.message, stack: error.stack },
        latency: Date.now() - startedAt,
        status: "error",
      });
      throw error;
    }
  },
};
