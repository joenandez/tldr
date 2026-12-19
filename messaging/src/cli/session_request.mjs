// tldr-27: the open request a session holds, from endpoint.list include_held_work (the daemon's own
// obligation and conversation rows), so an agent can tell what a live session is working on.

const clip = (text, max) =>
  text.length > max ? `${text.slice(0, max - 1)}…` : text;

/** One display line, at most `max` characters: free text (subjects, memory) must never read as another row. */
export const oneLine = (text, max) =>
  clip(String(text).replace(/\s+/g, " ").trim(), max);

// A Beads id opens the subject: "<prefix>-<hash>" whose hash has a digit or a numbered child (tldr-27, ac-hii1w,
// ac-jfv.254.2), then
// ":", a space, or the end. shortcut: digit-free ids (ac-jfv) are not recognised; that keeps "re-review" out.
const BEADS_PREFIX_RE =
  /^([a-z][a-z0-9]*-(?:[a-z0-9]*[0-9][a-z0-9]*(?:\.[0-9]+)*|[a-z0-9]+(?:\.[0-9]+)+))(?::\s*|\s+|$)(.*)$/s;

/** A conversation subject split into its Beads id (when it opens with one) and the rest. */
export function splitSubject(subject) {
  if (typeof subject !== "string" || subject.trim().length === 0)
    return { beads_id: null, title: null };
  const match = BEADS_PREFIX_RE.exec(subject.trim());
  if (!match) return { beads_id: null, title: subject.trim() };
  return { beads_id: match[1], title: match[2].trim() || null };
}

// The newest open request a session holds (tldr-27), from endpoint.list include_held_work; null when it holds none.
export function requestOf(endpoint) {
  const newest = endpoint.held_work[0];
  if (!newest) return null;
  return {
    work_id: newest.work_id,
    subject: newest.subject ?? null,
    ...splitSubject(newest.subject),
    updated_at: newest.updated_at,
    count: endpoint.held_work_count ?? endpoint.held_work.length,
  };
}

// endpoint.held_work reads at most this many sessions per call (the daemon's bound): rows past it read unknown.
export const HELD_WORK_ROWS = 50;

/**
 * `endpoints` (an endpoint.list page) with `held_work` and `held_work_count` on the first HELD_WORK_ROWS rows, from
 * endpoint.held_work. A daemon from before tldr-27 does not know the op: rows are returned as they are, so they
 * carry no request (unknown, never empty).
 */
export async function withHeldWork(client, endpoints, log) {
  const asked = endpoints
    .slice(0, HELD_WORK_ROWS)
    .map((endpoint) => endpoint.endpoint_id);
  if (asked.length === 0) return endpoints;
  let held;
  try {
    held =
      (await client.request("endpoint.held_work", { endpoint_ids: asked }))
        .held_work ?? {};
  } catch (error) {
    if (error?.code !== "malformed_request" || error?.details?.field !== "op")
      throw error;
    log({
      event: "agent_sessions.held_work",
      params: { asked: asked.length },
      result: { reason: "daemon_predates_held_work" },
      status: "degraded",
    });
    return endpoints;
  }
  return endpoints.map((endpoint) =>
    held[endpoint.endpoint_id]
      ? { ...endpoint, ...held[endpoint.endpoint_id] }
      : endpoint,
  );
}
