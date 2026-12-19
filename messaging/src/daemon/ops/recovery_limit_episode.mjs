// tldr-7 `recovery limit-ended`: the limit episode a run judges every session against. It comes from tldr's own
// refusal records, and is widened by the transcript stops of the sessions that hold open work.

const HOUR_MS = 60 * 60 * 1000;
export const DAY_MS = 24 * HOUR_MS;
const EPISODE_MARGIN_MS = HOUR_MS;

// When the current limit episode began, from tldr's own refusal records: 1 h before the first refusal among
// those within 24 h of the newest one; with no record in the last 7 days, the last 24 h.
export function episodeOf(db, nowMs) {
  const { newest } = db
    .prepare(
      "SELECT MAX(limit_refused_at) AS newest FROM claims WHERE limit_refused_at >= ?",
    )
    .get(new Date(nowMs - 7 * DAY_MS).toISOString());
  if (!newest) return episode(nowMs - DAY_MS, "default_24h");
  const { first } = db
    .prepare(
      "SELECT MIN(limit_refused_at) AS first FROM claims WHERE limit_refused_at >= ? AND limit_refused_at <= ?",
    )
    .get(new Date(Date.parse(newest) - DAY_MS).toISOString(), newest);
  return episode(Date.parse(first) - EPISODE_MARGIN_MS, "limit_records");
}

export const episode = (startMs, source) => ({
  startMs,
  start: new Date(startMs).toISOString(),
  source,
});

// The episode starts at the earlier of the record-based start and the earliest transcript stop within 24 h
// of the newest stop seen (an interactive or Helm session can hit the limit before tldr's first refusal).
// Only a record-based episode is widened: with no records the window is the last 24 h.
export function widened(base, probes) {
  const stops = probes.flatMap((p) => (p.stop ? [Date.parse(p.stop.at)] : []));
  if (base.source !== "limit_records" || stops.length === 0) return base;
  const floor = Math.max(...stops) - DAY_MS;
  const earliest = Math.min(...stops.filter((at) => at >= floor));
  return earliest < base.startMs ? episode(earliest, "transcript_stop") : base;
}
