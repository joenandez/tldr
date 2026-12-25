// Polls the issuer's revocation feed (interface v1) and applies it. GET <url>?since=<cursor>
// with Authorization: Bearer <secret>; the secret is read from a 0600 file on every poll and never logged.
// Body { revocations: [{ sub, before, kind }], cursor, keys }; `keys` is ignored: only --issuer-keys pins keys.
// A failed poll (5xx, 401, 404, bad JSON, timeout) changes nothing and is retried on the next tick.
import { readFileSync } from "node:fs";
import { refuse, staleCode } from "./hello.mjs";

export const POLL_MS = 15_000;
const TIMEOUT_MS = 10_000;
// The feed is untrusted input applied in one transaction: cap it. One row is ~150 bytes, so the full set
// fits ~25k revoked subjects. Over a cap the poll fails (state kept, logged too_large); the issuer must page.
export const MAX_FEED_BYTES = 4 * 1024 * 1024;
export const MAX_FEED_ROWS = 20_000;

async function request(feed, cursor) {
  const url = new URL(feed.url);
  if (cursor) url.searchParams.set("since", cursor);
  const secret = readFileSync(feed.secretFile, "utf8").trim();
  const { fetch: doFetch } = feed; // unbound: a bare call, as globalThis.fetch expects
  return doFetch(url, {
    headers: { authorization: `Bearer ${secret}` },
    signal: AbortSignal.timeout(TIMEOUT_MS),
  });
}

const parseJson = (text) => {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
};

// Streams the body and stops past the cap (leaving the loop cancels the stream), so an oversized or
// endless body never sits in memory; a declared length over the cap is refused unread.
async function readBody(res) {
  if (Number(res.headers.get("content-length") ?? 0) > MAX_FEED_BYTES) {
    await res.body?.cancel();
    return { tooLarge: true };
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of res.body ?? []) {
    size += chunk.byteLength;
    if (size > MAX_FEED_BYTES) return { tooLarge: true };
    chunks.push(chunk);
  }
  return { body: parseJson(Buffer.concat(chunks).toString("utf8")) };
}

// The code that makes a 200 feed unusable, or null.
const problem = ({ tooLarge, body }) => {
  if (tooLarge || body?.revocations?.length > MAX_FEED_ROWS) return "too_large";
  return Array.isArray(body?.revocations) ? null : "bad_json";
};

// { body } on a usable feed, else { fail } holding the log fields that say why not.
async function parseFeed(res) {
  if (res.status !== 200)
    return { fail: { status: res.status, code: "bad_status" } };
  const read = await readBody(res);
  const code = problem(read);
  return code ? { fail: { status: 200, code } } : { body: read.body };
}

// A failure while reading the body (the 10 s timeout mid-stream) is a failed fetch too.
async function fetchFeed(feed, cursor) {
  try {
    return await parseFeed(await request(feed, cursor));
  } catch (e) {
    return { fail: { code: "fetch_failed", error: e.name } };
  }
}

// After the commit: matching live sockets learn their token (or host) is gone.
function sweep({ store, hub }, iss, { subs, notify }) {
  let closed = 0;
  for (const sub of subs)
    for (const id of store.hostsOfSubject(iss, sub)) {
      const s = hub.live.get(id);
      const code = s && staleCode(s);
      if (code) {
        refuse(s, code, id);
        closed += 1;
      }
    }
  for (const id of notify) if (hub.online(id)) hub.nudge(id);
  return closed;
}

// feed: { url, secretFile, iss, fetch? }. ctx: { store, hub, clock, log } (the relay's).
export function createPoller(ctx, feed) {
  const { store, clock, log } = ctx;
  const source = { ...feed, fetch: feed.fetch ?? globalThis.fetch };
  let cursor = null; // in memory: a restart does a full fetch, which rebuilds the table
  let timer = null;
  let stopped = false;

  async function pollOnce() {
    const t0 = clock.now();
    const fields = (f) => ({ ...f, latency_ms: clock.now() - t0 });
    const { body, fail } = await fetchFeed(source, cursor);
    if (fail) {
      log("relay_revocations_poll", fields({ level: "warn", ...fail }));
      return;
    }
    const applied = store.applyRevocations(feed.iss, body.revocations);
    if (typeof body.cursor === "string") cursor = body.cursor;
    const closed = sweep(ctx, feed.iss, applied);
    log(
      "relay_revocations_poll",
      fields({
        status: 200,
        rows: body.revocations.length,
        applied: applied.subs.length,
        closed,
      }),
    );
  }

  const loop = async () => {
    try {
      await pollOnce();
    } catch (e) {
      log("relay_revocations_poll", {
        level: "error",
        code: "internal",
        error: e.message,
        stack: e.stack,
      });
    }
    if (!stopped) timer = clock.setTimeout(loop, POLL_MS);
  };

  return {
    pollOnce,
    // Resolves after the first (full) poll; later polls run every POLL_MS on the relay's clock.
    start: () => loop(),
    stop() {
      stopped = true;
      clock.clearTimeout(timer);
    },
  };
}
