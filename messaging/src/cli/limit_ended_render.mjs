// The human summary of `recovery limit-ended` (tldr-7): counts first, then the sessions that need the reader (noted,
// observed, and skipped ones with a next step); everything else is one tally line. `--json` keeps every entry.
//
// Text an agent supplied (cwd, session id, reasons) is printed without control characters: C0, DEL and C1, so an
// ESC sequence cannot rewrite the terminal. A `next_step` is printed as is: its quoted arguments are the command.
const CONTROL = /[\u0000-\u001f\u007f-\u009f]/gu;
const clean = (text) => String(text).replace(CONTROL, "");
const where = (entry) =>
  clean(
    `${entry.runtime ?? "endpoint"} ${entry.session_id ?? entry.endpoint_id}${entry.cwd ? ` in ${entry.cwd}` : ""}`,
  );

function section(title, entries, describe) {
  if (entries.length === 0) return [];
  return [
    `${title}: ${entries.length}`,
    ...entries.map((e) => `  ${describe(e)}`),
  ];
}

// State and owner facts of a skip that needs the user: why nothing carried the note.
const ownerLine = (owner) => {
  const who = !owner.recorded
    ? "no owner recorded"
    : owner.exited_at
      ? `owner pid ${owner.pid} exited ${owner.exited_at}`
      : `owner pid ${owner.pid} alive`;
  return `${who}, launch token ${owner.launch_token ? "yes" : "no"}`;
};
const facts = ({ state, owner }) =>
  clean(`state ${state}, ${ownerLine(owner)}`);
// What was observed after the notes (recovery_limit_observe.mjs): note read or not, the request, the owner.
const observedFacts = (e) =>
  clean(
    `state ${e.state}, note ${e.facts.note_read_at ? "read" : "unread"}, request ${e.facts.request_state}, ${ownerLine(e.facts.owner)}${e.facts.transcript === "read" ? "" : `, transcript ${e.facts.transcript}`}`,
  );
const CLASS_TITLE = {
  resumed: "resumed",
  limit_still_active: "limit still active",
  not_resumed_yet: "not resumed yet",
  not_resumable: "nothing to resume",
};

const tally = (items) => {
  const by = {};
  for (const item of items) by[item] = (by[item] ?? 0) + 1;
  return Object.entries(by)
    .map(([name, n]) => `${name} ${n}`)
    .join(", ");
};
// A skip is listed when it tells the reader what to do; the rest are counted by reason.
const needsReader = (entry) => Boolean(entry.next_step);
const REASON_WORDS = {
  no_open_work: "no open work",
  not_limit_stopped: "not limit-stopped",
  no_transcript: "no transcript",
};
const reasonWords = (reason) =>
  REASON_WORDS[reason] ?? clean(reason).replace(/_/gu, " ");
// "455 no open work, 19 not limit-stopped": most common first.
const countsLine = (entries) => {
  const by = new Map();
  for (const e of entries) by.set(e.reason, (by.get(e.reason) ?? 0) + 1);
  return [...by]
    .sort((a, b) => b[1] - a[1])
    .map(([reason, n]) => `${n} ${reasonWords(reason)}`)
    .join(", ");
};

function header(result) {
  const dry = result.dry_run ? " (dry run: nothing written)" : "";
  const why = tally(result.rewake.rewoken.map((wake) => wake.why));
  return [
    `limit-ended${result.runtime ? ` for ${result.runtime}` : ""}${dry}`,
    `limit episode since ${result.episode.start} (${result.episode.source})`,
    `wakes ${result.dry_run ? "to re-fire" : "re-fired or released"}: ${result.counts.rewoken}${why ? ` (${why})` : ""}; skipped ${result.rewake.counts.skipped}`,
  ];
}

const describeNoted = (e) =>
  `${where(e)}: ${e.notes.length} note${e.notes.length === 1 ? "" : "s"}${e.replayed ? " (already written)" : ""}`;
const nextLine = (e) => (e.next_step ? [`      next: ${e.next_step}`] : []);
const describeObserved = (e) =>
  [
    `${where(e)}: ${CLASS_TITLE[e.class]}`,
    ...(e.facts ? [`      ${observedFacts(e)}`] : []),
    ...nextLine(e),
  ].join("\n");
const describeSkipped = (e) =>
  [
    `${where(e)}: ${clean(e.reason)}`,
    ...(e.state ? [`      ${facts(e)}`] : []),
    ...nextLine(e),
  ].join("\n");

export function renderLimitEnded(result) {
  const told = result.skipped.filter(needsReader);
  const rest = result.skipped.filter((e) => !needsReader(e));
  return [
    ...header(result),
    ...section(
      `sessions ${result.dry_run ? "to note" : "noted"}`,
      result.noted,
      describeNoted,
    ),
    ...section(
      "observed after the notes",
      result.observed ?? [],
      describeObserved,
    ),
    ...(result.observation_error
      ? [
          `observation stopped: ${clean(result.observation_error)} (the notes are written; rerun to observe again)`,
        ]
      : []),
    ...section("sessions skipped", told, describeSkipped),
    ...(rest.length > 0 ? [`also checked: ${countsLine(rest)}`] : []),
  ].join("\n");
}
