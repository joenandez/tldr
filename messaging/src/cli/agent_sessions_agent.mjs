// `agent sessions --agent <name>` (tldr-27): what each live session of one Academy agent is working on, so a
// caller can judge whether its ask belongs in one of them or in a new session (`--to academy:<name>`).
// Rows come from endpoint.list in the agent's home with the open request each session holds; memory lines
// (Now/Note) come from Backstory or Subspace observations when they exist. Live (busy/idle) only by default;
// `--all` lists every session, ended ones included.

import { isProxySession } from "./remote_address.mjs";
import {
  deriveSessionState,
  sessionHandlesFor,
  sessionRow,
} from "./agent_sessions.mjs";
import { oneLine, withHeldWork } from "./session_request.mjs";
import { readSessionMemory } from "./session_memory_read.mjs";
import { lookupAcademyAgent } from "../integrations/academy_directory.mjs";

const LIST_LIMIT = 1000;
const TEXT_ROWS = 10;
const TITLE_MAX = 90;
const LINE_MAX = 140;
const LIVE = new Set(["busy", "idle"]);

function debugLog(fields) {
  if (!process.env.TIGHTBEAM_HOOK_DEBUG) return;
  try {
    process.stderr.write(
      `${JSON.stringify({ component: "tightbeam-agent", ...fields })}\n`,
    );
  } catch {
    // Diagnostics never change the result.
  }
}

/** Time since last activity, compact: 16m, 1h38m, 19h, 3d. */
export function compactAge(iso, now) {
  const minutes = Math.max(0, Math.floor((now - Date.parse(iso)) / 60_000));
  // The first band the age falls under; NaN (no timestamp) falls through to "?".
  const band = [
    [60, () => `${minutes}m`],
    [120, () => `1h${minutes - 60}m`],
    [48 * 60, () => `${Math.floor(minutes / 60)}h`],
    [Infinity, () => `${Math.floor(minutes / (24 * 60))}d`],
  ].find(([below]) => minutes < below);
  return band ? band[1]() : "?";
}

// A row with no `request` key came from a daemon that predates tldr-27: unknown, not empty.
function requestLabel(row) {
  if (!Object.hasOwn(row, "request")) return "(request unknown)";
  if (!row.request) return "(no open request)";
  // A request with no subject is named by its work id so the row never reads as holding nothing.
  return (
    row.request.beads_id ?? (row.request.title ? null : row.request.work_id)
  );
}

function rowLines(row, now) {
  const head = [
    row.short_id + (row.you ? " (you)" : ""),
    row.state,
    compactAge(row.last_active_at, now),
    requestLabel(row),
  ]
    .filter(Boolean)
    .join("  ");
  const lines = [head];
  if (row.request?.title)
    lines.push(`  ${oneLine(row.request.title, TITLE_MAX)}`);
  if (row.memory?.now)
    lines.push(`  Now:  ${oneLine(row.memory.now, LINE_MAX)}`);
  if (row.memory?.note)
    lines.push(`  Note: ${oneLine(row.memory.note, LINE_MAX)}`);
  return lines;
}

function header(result) {
  const { name } = result.agent;
  const count = result.sessions.length;
  const cut = result.truncated ? ` · newest ${count} shown` : "";
  const hidden =
    result.hidden > 0
      ? ` · ${result.hidden}${result.hidden_truncated ? "+" : ""} older hidden (--all)`
      : "";
  // tldr-33: memory that could not be read is unknown, not empty: say so once, and whether it was slow or failed.
  const memory =
    {
      ok: "",
      budget_exceeded: " · memory unknown (slow)",
    }[result.memory_status] ?? " · memory unknown (failed)";
  return `${name} · ${count} ${result.scope}${cut}${hidden}${memory}`;
}

/** The text view: a header, up to 10 rows (request, then Now/Note), and the rule for picking one. */
export function renderAgentSessions(result, { now = Date.now() } = {}) {
  const { name } = result.agent;
  const sessions = result.sessions;
  if (sessions.length === 0)
    return `${header(result)}\nStart one with --to academy:${name}.`;
  const lines = [header(result)];
  for (const row of sessions.slice(0, TEXT_ROWS))
    lines.push(...rowLines(row, now));
  if (sessions.length > TEXT_ROWS)
    lines.push(`… ${sessions.length - TEXT_ROWS} more (--json lists them)`);
  lines.push(
    `Send to a session (--to session:<id>) only when its request or Now line matches your ask and you share a thread with it (or a parent request); otherwise start one with --to academy:${name}.`,
  );
  return lines.join("\n");
}

const keep = (filters) => (row) =>
  filters.state
    ? row.state === filters.state
    : filters.all || LIVE.has(row.state);

// The default view (and --state busy|idle) reads live sessions only, so stopped ones can never crowd a live one
// out of the limit; a second, plain read counts the rest.
const liveView = (filters) =>
  !filters.all && (!filters.state || LIVE.has(filters.state));

const usable = (endpoint) =>
  typeof endpoint.provider_session_id === "string" &&
  endpoint.provider_session_id.length > 0 &&
  !isProxySession(endpoint.provider_session_id, endpoint.authority_name);

async function readHome(client, { cwd, filters, now, log }) {
  // shortcut: matches the home exactly as sessions registered it; a session that reported a symlinked path is missed.
  const base = {
    authority_reference: cwd,
    order_by: "updated_at",
    limit: LIST_LIMIT,
    ...(filters.runtime ? { runtime: filters.runtime } : {}),
  };
  if (!liveView(filters)) {
    const includeClosed = filters.all === true || filters.state === "ended";
    const listed = await client.request("endpoint.list", {
      ...base,
      include_closed: includeClosed,
    });
    return { listed, hidden: 0, hiddenTruncated: false };
  }
  const listed = await client.request("endpoint.list", {
    ...base,
    include_closed: false,
    active_after: new Date(now).toISOString(),
  });
  return { listed, ...(await countHidden(client, base, log)) };
}

// The hidden count is a hint: a smaller read than the list, and a failed one (an oversized frame, an old
// daemon) leaves it unknown instead of failing the list.
const HIDDEN_LIMIT = 200;
async function countHidden(client, base, log) {
  try {
    const rest = await client.request("endpoint.list", {
      ...base,
      include_closed: false,
      limit: HIDDEN_LIMIT,
    });
    const hidden = (rest.endpoints ?? [])
      .filter(usable)
      .filter(
        (endpoint) => !LIVE.has(deriveSessionState(endpoint).state),
      ).length;
    return { hidden, hiddenTruncated: rest.truncated === true };
  } catch (error) {
    log({
      event: "agent_sessions.hidden_count",
      status: "degraded",
      result: { code: error.code ?? "error" },
    });
    return { hidden: null, hiddenTruncated: false };
  }
}

/**
 * Lists one Academy agent's sessions with the request each holds and its memory lines.
 * @param {{request: Function}} client
 * @param {{session: object|null, filters: {agent: string, all?: boolean, state?: string|null, runtime?: string|null}}} options
 *   the caller's session (marks `you`) or null, the filters, and injectable now/log/lookupAgent/readMemory/handlesFor
 */
export async function listOneAgent(
  client,
  {
    session = null,
    filters,
    now = Date.now(),
    log = debugLog,
    lookupAgent = lookupAcademyAgent,
    readMemory = readSessionMemory,
    handlesFor = sessionHandlesFor,
  },
) {
  const started = Date.now();
  const { cwd } = lookupAgent(filters.agent, { log });
  const { listed, hidden, hiddenTruncated } = await readHome(client, {
    cwd,
    filters,
    now,
    log,
  });
  const matching = (listed.endpoints ?? [])
    .filter(usable)
    .filter((endpoint) =>
      keep(filters)({ state: deriveSessionState(endpoint).state }),
    );
  const shown = (await withHeldWork(client, matching, log)).map((endpoint) =>
    sessionRow(endpoint, {
      callerEndpointId: session?.endpoint_id ?? null,
      callerCwd: session?.authority_reference ?? null,
    }),
  );
  // Handles unique among every known session, so each one works as --to session:<handle>.
  // Proven handles for the rows the text shows; JSON rows past them carry the full id (proving each costs a read).
  const proven = await handlesFor(
    client,
    shown.slice(0, TEXT_ROWS).map((row) => row.session_id),
    { log },
  );
  const handleOf = (id, index) => (index < TEXT_ROWS ? proven(id) : id);

  const { status: memoryStatus, entries: memory } = await readMemory(
    shown.map((row) => row.session_id),
    { now, log, cwd },
  );
  // A row with no `memory` key: memory was not read (unknown); null: read, and none.
  const sessions = shown.map((row, index) => ({
    ...row,
    short_id: handleOf(row.session_id, index),
    ...(memoryStatus === "ok"
      ? { memory: memory.get(row.session_id) ?? null }
      : {}),
  }));
  const result = {
    outcome: "committed",
    agent: { name: filters.agent, cwd },
    scope: filters.state ?? (filters.all ? "sessions" : "live"),
    complete: listed.truncated !== true,
    truncated: listed.truncated === true,
    count: sessions.length,
    hidden,
    hidden_truncated: hiddenTruncated,
    memory_status: memoryStatus,
    ...(filters.all ? { includes_ended: true } : {}),
    sessions,
  };
  log({
    event: "agent_sessions.agent",
    params: {
      agent: filters.agent,
      all: filters.all === true,
      state: filters.state ?? null,
    },
    result: {
      count: sessions.length,
      hidden,
      with_request: sessions.filter((row) => row.request).length,
      request_unknown: sessions.filter((row) => !Object.hasOwn(row, "request"))
        .length,
      with_memory: memory.size,
      memory_status: memoryStatus,
      truncated: result.truncated,
    },
    status: "ok",
    latency_ms: Date.now() - started,
  });
  return { ...result, rendered: renderAgentSessions(result, { now }) };
}
