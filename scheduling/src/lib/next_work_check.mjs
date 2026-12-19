// acad-71: `schedule.next_work_check` lets a job say when it next has real work,
// so a stopped cloud host is not woken for a slot that would do nothing.
// Helm stays generic: it runs the argv, reads one JSON line, and never knows
// what the command checks. Every doubt fails open (the plain slot).
import { isAbsolute } from "node:path";
import { computeNextForRecurring, parseEvery } from "./schedule_eval.mjs";

// A check time further out than this is not trusted: the plain slot (fail open).
const HORIZON_MS = 5 * 365 * 24 * 60 * 60_000;
const MINUTE_MS = 60_000;

export const isRecord = (v) =>
  Boolean(v) && typeof v === "object" && !Array.isArray(v);
export const isString = (v) => typeof v === "string";
export const checkKey = (scopeId, jobId) => `${scopeId}\u0000${jobId}`;

/** Keeps a well-formed check; a malformed value is kept as given so validation can reject it. */
export function normalizeNextWorkCheck(value) {
  if (!isRecord(value)) return value ?? null;
  return {
    command: value.command,
    args: value.args ?? [],
    env: value.env ?? {},
  };
}

/** True for null/undefined or { command: absolute path, args: string[], env: {string: string} }. */
export function nextWorkCheckValid(value) {
  if (value === null || value === undefined) return true;
  if (!isRecord(value)) return false;
  const { command, args, env } = value;
  return [
    isString(command) && isAbsolute(command),
    Array.isArray(args) && args.every(isString),
    isRecord(env) && Object.values(env).every(isString),
  ].every(Boolean);
}

/** `--next-work-check-json`: only an explicit "null" or "" clears the check.
 * parseArgs reads both a bare flag and `""` as `true`, so argv tells them apart. */
export function parseNextWorkCheckFlag(raw, argv = process.argv) {
  const at = argv.indexOf("--next-work-check-json");
  const explicitEmpty = at >= 0 && argv[at + 1] === "";
  if (raw === "null" || (raw === true && explicitEmpty)) return null;
  if (raw === true)
    throw new Error(
      "--next-work-check-json needs a value: a JSON object, or null to clear",
    );
  try {
    return JSON.parse(raw);
  } catch (err) {
    throw new Error(
      `--next-work-check-json must be valid JSON: ${err.message}`,
    );
  }
}

/** A patch schedule without a type only touches the fields it names. */
export function patchSchedule(existing, patch) {
  return existing && isRecord(patch?.schedule) && !patch.schedule.type
    ? { schedule: { ...existing.schedule, ...patch.schedule } }
    : {};
}

const nextRecurringMs = (job, workAtMs) => {
  const from = Math.ceil(workAtMs / MINUTE_MS) * MINUTE_MS - MINUTE_MS;
  const next = computeNextForRecurring(
    job.schedule.cron,
    job.schedule.timezone || Intl.DateTimeFormat().resolvedOptions().timeZone,
    new Date(from).toISOString(),
  );
  return Date.parse(next || ""); // null (no slot within the search guard) is NaN
};

const nextIntervalMs = (job, slotMs, workAtMs) => {
  const step = parseEvery(job.schedule.every);
  return step ? slotMs + Math.ceil((workAtMs - slotMs) / step) * step : NaN;
};

// The first slot of the job at or after workAtMs, from its plain slot (ms).
// NaN = no such slot (an unknown type, or the cron search found none). Throws on bad math.
function firstSlotAtOrAfter(job, slotMs, workAtMs) {
  const { type } = job.schedule;
  let ms = NaN;
  if (slotMs >= workAtMs) ms = slotMs;
  else if (type === "recurring") ms = nextRecurringMs(job, workAtMs);
  else if (type === "interval") ms = nextIntervalMs(job, slotMs, workAtMs);
  return ms;
}

/** The job's wake moved to the first slot at or after the check's time.
 * Returns { at: iso } or { at: null } (a slot past end_at never runs), or
 * { error } when the math fails, the time is out of range, or the job is a
 * once job whose only slot is before the check's time: the caller keeps the
 * plain slot (fail open). Never throws. */
export function moveSlot(job, slot, workAtMs) {
  let result;
  try {
    const slotMs = Date.parse(slot);
    if (!Number.isFinite(slotMs) || !Number.isFinite(workAtMs))
      result = { error: "bad_time" };
    else if (workAtMs - slotMs > HORIZON_MS)
      result = { error: "beyond_horizon" };
    else if (job.schedule.type === "once" && slotMs < workAtMs)
      result = { error: "once_slot_before_check" }; // its only slot: keep it
    else result = settleSlot(job, firstSlotAtOrAfter(job, slotMs, workAtMs));
  } catch {
    result = { error: "slot_math_failed" };
  }
  return result;
}

function settleSlot(job, ms) {
  if (!Number.isFinite(ms)) return { error: "no_slot_after_check" };
  const pastEnd = ms > Date.parse(job.schedule.end_at || ""); // a slot past end_at never runs
  return pastEnd ? { at: null } : { at: new Date(ms).toISOString() };
}
