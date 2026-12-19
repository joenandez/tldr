// `recovery limit-ended --wait`: after the apply, observe whether the notes resumed their sessions. The CLI polls
// the daemon's read-only `recovery.limit_observed` (the daemon never blocks), prints each session the moment it
// resolves and a "waiting" line about every 10 s or when the count changes, and ends once every session is
// resolved (resumed, limit_still_active) or the wait ends. The daemon answers with database facts only; this side
// reads each session's transcript (the path the apply named) and classifies (limit_observe_classify.mjs). The wait
// length comes from the apply's result (`observe_wait_ms`: the resumer's own spawn window plus a margin, owned by
// the daemon). A failed poll never loses the apply: the notes are written, so the result comes back with
// `observation_error` and the entries seen so far.
// `options` is the test seam (clock, sleep, poll, progress, io); the verb passes none.

import { observeEntry } from "./limit_observe_classify.mjs";

const POLL_MS = 2_000;
const TICK_MS = 10_000;
const MAX_WAIT_MS = 600_000;
// Used when the apply carries no usable wait: the daemon's own value is SPAWN_LEASE_MS (resumer.mjs, 180 s)
// + OBSERVE_MARGIN_MS (ops/recovery_limit_observe.mjs, 15 s). cli/ may not import daemon/; a test pins the two together.
export const FALLBACK_WAIT_MS = 195_000;
const RESOLVED = ["resumed", "limit_still_active", "not_resumable"];
const label = (entry) =>
  `${entry.runtime ?? "endpoint"} ${entry.session_id ?? entry.endpoint_id}`;

const RESOLVED_TITLE = {
  resumed: "resumed",
  limit_still_active: "limit still active",
  not_resumable: "nothing to resume",
};
const resolvedLine = (entry) =>
  `${RESOLVED_TITLE[entry.class]}: ${label(entry)}`;

const toStderr = (line) => process.stderr.write(`${line}\n`);
const sleepFor = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A missing, non-numeric or absurd wait must not spin or hang the command.
const waitOf = (ms) =>
  Number.isFinite(ms) && ms > 0 ? Math.min(ms, MAX_WAIT_MS) : FALLBACK_WAIT_MS;

// The sessions to observe: a real run's notes that have message ids.
const targetsOf = (result) =>
  result.dry_run
    ? []
    : result.noted.flatMap((e) => {
        const ids = e.notes.map((n) => n.message_id).filter(Boolean);
        return ids.length > 0
          ? [{ endpoint_id: e.endpoint_id, ids, transcript: e.transcript }]
          : [];
      });

// Records each answer; a session that has just resolved is announced once.
function absorb(entries, final, progress) {
  for (const entry of entries) {
    const first = !RESOLVED.includes(final.get(entry.endpoint_id)?.class);
    final.set(entry.endpoint_id, entry);
    if (first && RESOLVED.includes(entry.class)) progress(resolvedLine(entry));
  }
}

// "waiting on N sessions" when N changed or about 10 s passed since the last one; returns the new tick state.
function tick(waiting, last, { nowMs, progress }) {
  const n = waiting.length;
  if (n === last.n && nowMs - last.at < TICK_MS) return last;
  progress(`waiting on ${n} session${n === 1 ? "" : "s"}`);
  return { at: nowMs, n };
}

// One poll: the daemon's facts for the waiting sessions, each classified with its own transcript.
async function poll(client, waiting, io) {
  const { entries } = await client.request("recovery.limit_observed", {
    endpoints: waiting.map((t) => ({
      endpoint_id: t.endpoint_id,
      message_ids: t.ids,
    })),
  });
  const files = new Map(waiting.map((t) => [t.endpoint_id, t.transcript]));
  return entries.map((e) => observeEntry(e, files.get(e.endpoint_id), io));
}

// Polls until every session resolved or the deadline passes. Throws on a failed poll (the caller keeps `final`).
async function pollLoop(client, targets, { options, deadline, final, io }) {
  const {
    now = Date.now,
    sleep = sleepFor,
    pollMs = POLL_MS,
    progress = toStderr,
  } = options;
  let waiting = targets;
  let lastTick = { at: -Infinity, n: -1 };
  for (;;) {
    // Polls are sequential on purpose: each answer decides who is still waited on.
    // eslint-disable-next-line no-await-in-loop
    absorb(await poll(client, waiting, io), final, progress);
    waiting = waiting.filter(
      (t) => !RESOLVED.includes(final.get(t.endpoint_id)?.class),
    );
    if (waiting.length === 0 || now() >= deadline) return;
    lastTick = tick(waiting, lastTick, { nowMs: now(), progress });
    // eslint-disable-next-line no-await-in-loop
    await sleep(Math.min(pollMs, Math.max(0, deadline - now())));
  }
}

/**
 * The apply's `result` with `observed`: one classified entry per noted session. A dry run, or no notes, waits for
 * nothing. A poll that fails keeps the result, adds `observation_error`, and lists what was observed so far.
 */
export async function observeUntilResolved(client, result, options = {}) {
  const targets = targetsOf(result);
  if (targets.length === 0) return { ...result, observed: [] };
  const now = options.now ?? Date.now;
  const deadline = now() + waitOf(options.waitMs ?? result.observe_wait_ms);
  const final = new Map();
  let failure = null;
  try {
    // The daemon's own transcript roots travel with the apply: the CLI may run with other env.
    const io = { ...options.io, daemonRoots: result.transcript_roots };
    await pollLoop(client, targets, { options, deadline, final, io });
  } catch (error) {
    failure = error?.message ?? String(error);
    (options.progress ?? toStderr)(`observation stopped: ${failure}`);
  }
  return {
    ...result,
    observed: targets.map((t) => final.get(t.endpoint_id)).filter(Boolean),
    ...(failure ? { observation_error: failure } : {}),
  };
}
