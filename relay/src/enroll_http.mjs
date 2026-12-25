// HTTP side: GET /healthz, POST /v0/enroll.
import { RelayError } from "./errors.mjs";
import { isLocalToken } from "./issuers.mjs";
import { welcomeFrame } from "./session.mjs";
import { refuse } from "./hello.mjs";

const MAX_BODY = 8 * 1024;
const STATUS = {
  token_invalid: 401,
  token_revoked: 401,
  token_used: 409,
  token_expired: 410,
  label_taken: 409,
  key_in_use: 409,
  replace_target_invalid: 409,
  bad_request: 400,
};

const send = (res, status, body) => {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body));
};

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (c) => {
      size += c.length;
      if (size > MAX_BODY)
        reject(new RelayError("bad_request", "body too large"));
      else chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

function parseEnroll(text) {
  let b;
  try {
    b = JSON.parse(text);
  } catch {
    throw new RelayError("bad_request", "not JSON");
  }
  const ok =
    b &&
    typeof b.token === "string" &&
    typeof b.public_key === "string" &&
    (b.label === undefined || typeof b.label === "string");
  if (!ok)
    throw new RelayError(
      "bad_request",
      "token and public_key are required strings",
    );
  return { token: b.token, publicKey: b.public_key, label: b.label };
}

// The row is off-box before the host hears of it. False (and a log line) when the sync failed.
const synced = (ctx, t0) =>
  ctx.durable().then(
    () => true,
    (e) => {
      ctx.log("relay_durable_failed", {
        route: "enroll",
        status: 503,
        code: e.code,
        error: e.message,
        latency_ms: ctx.clock.now() - t0,
      });
      return false;
    },
  );

const storeEnroll = (ctx, body) =>
  isLocalToken(body.token)
    ? ctx.store.enroll({ ...body, replay: Boolean(ctx.durable) })
    : ctx.store.enrollSigned({
        claims: ctx.issuers.verifyToken(body.token),
        publicKey: body.publicKey,
      });

function announce(ctx, rotated, notify) {
  // Another install took this identity's key; its old socket is cut.
  const old = rotated && ctx.hub.live.get(rotated);
  if (old) refuse(old, "key_rotated", rotated);
  // Connected hosts learn the new peer now (their connector rewrites peers.json from this welcome).
  for (const s of ctx.hub.live.values())
    if (s !== old) s.send(welcomeFrame(ctx, ctx.store.getHost(s.hostId)));
  // Senders whose mail to the replaced host failed back pull their receipts now.
  for (const id of notify) if (ctx.hub.online(id)) ctx.hub.nudge(id);
}

async function enroll(req, res, ctx) {
  const t0 = ctx.clock.now();
  try {
    const body = parseEnroll(await readBody(req));
    const { notify = [], rotated, ...out } = storeEnroll(ctx, body);
    if (ctx.durable && !(await synced(ctx, t0)))
      return send(res, 503, { error: { code: "durable_unavailable" } });
    announce(ctx, rotated, notify);
    ctx.log("relay_enroll", {
      status: "ok",
      host_id: out.host_id,
      label: out.label,
      failed_back_to: notify.length,
      latency_ms: ctx.clock.now() - t0,
    });
    send(res, 200, out);
  } catch (e) {
    if (!(e instanceof RelayError)) throw e;
    ctx.log("relay_enroll", {
      status: "refused",
      code: e.code,
      latency_ms: ctx.clock.now() - t0,
    });
    send(res, STATUS[e.code] ?? 400, { error: { code: e.code } });
  }
}

const ROUTES = {
  "GET /healthz": (req, res) => send(res, 200, { ok: true }),
  "POST /v0/enroll": (req, res, ctx) =>
    enroll(req, res, ctx).catch((e) => {
      ctx.log("relay_enroll_error", { error: e.message, stack: e.stack });
      send(res, 500, { error: { code: "internal" } });
    }),
};

export function httpHandler(ctx) {
  return (req, res) => {
    const path = (req.url ?? "").split("?")[0];
    const route = ROUTES[`${req.method} ${path}`];
    if (route) route(req, res, ctx);
    else if (path in { "/healthz": 1, "/v0/enroll": 1 })
      send(res, 405, { error: { code: "method_not_allowed" } });
    else send(res, 404, { error: { code: "not_found" } });
  };
}
