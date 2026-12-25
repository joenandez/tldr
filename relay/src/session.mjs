// One WebSocket session: challenge, hello, then frames. One live socket per host.
import { randomBytes } from "node:crypto";
import {
  PING_INTERVAL_MS,
  PONG_TIMEOUT_MS,
  validateFrame,
} from "../../messaging/src/protocol/relay_wire.mjs";
import { HANDLERS, reject, wakerFailed } from "./frames.mjs";
import { clientOf, logLimited, refused } from "./limits.mjs";
import { clearOldConflict } from "./conflict.mjs";
import { onHello, refuse, staleCode, welcomeFrame } from "./hello.mjs";
import { onPong, probeGone } from "./probe.mjs";

const HELLO_DEADLINE_MS = 10_000; // a socket that has not said hello by then is closed
// Past SOFT_UNHELLOED sockets that have not said hello, a new socket gets SHORT_HELLO_DEADLINE_MS instead of
// HELLO_DEADLINE_MS. (Refusals are limits.mjs: per client, and a global ceiling.)
export { welcomeFrame };
export const SOFT_UNHELLOED = 32;
const SHORT_HELLO_DEADLINE_MS = 2_000;

const peerOf = (req) =>
  String(
    req.headers["cf-connecting-ip"] ??
      `${req.socket.remoteAddress}:${req.socket.remotePort}`,
  ).slice(0, 80);

function parseJson(data) {
  try {
    return JSON.parse(data.toString("utf8"));
  } catch {
    return null;
  }
}

function onFrame(s, data) {
  const f = parseJson(data);
  const v = f
    ? validateFrame(f)
    : { ok: false, code: "bad_json", field: "frame" };
  if (!s.hostId) {
    if (v.ok && f.t === "hello") onHello(s, f);
    else refuse(s, "auth_failed", f?.host_id ?? "");
  } else if (!v.ok) reject(s, f?.env?.id, v);
  else if (HANDLERS[f.t]) HANDLERS[f.t](s, f);
  else reject(s, "", { code: "unexpected_frame", field: "t" });
}

function tick(s) {
  const { ctx } = s;
  if (s.dead) return;
  const stale = s.hostId && staleCode(s);
  if (ctx.clock.now() - s.lastSeen > PONG_TIMEOUT_MS) {
    ctx.log("relay_ping_timeout", { host_id: s.hostId, peer: s.peer });
    s.ws.terminate();
  } else if (stale) {
    refuse(s, stale, s.hostId);
  } else {
    if (clearOldConflict(s))
      s.send(welcomeFrame(ctx, ctx.store.getHost(s.hostId))); // the live socket learns the flag is gone
    s.ws.ping();
    s.timer = ctx.clock.setTimeout(() => tick(s), PING_INTERVAL_MS);
  }
}

function onClose(s) {
  const { ctx } = s;
  s.dead = true;
  ctx.unhelloed.delete(s);
  ctx.clock.clearTimeout(s.timer);
  ctx.clock.clearTimeout(s.helloTimer);
  s.cancelProbe?.();
  if (s.hostId && !s.replaced && ctx.hub.live.get(s.hostId) === s) {
    ctx.hub.live.delete(s.hostId);
    ctx.log("relay_disconnect", { host_id: s.hostId, peer: s.peer });
    Promise.resolve()
      .then(() => ctx.waker.onDisconnect(s.hostId))
      .catch(wakerFailed(ctx, s.hostId));
  }
  probeGone(s); // after the live map is updated: a probing newcomer decides on it
}

export function handleConnection(ws, req, ctx) {
  const s = {
    ws,
    ctx,
    hostId: null,
    peer: peerOf(req),
    client: clientOf(req, ctx.clientIpHeader),
    nonce: randomBytes(16).toString("hex"),
    lastSeen: ctx.clock.now(),
    dead: false,
    replaced: false,
    timer: null,
  };
  ws.on("error", (e) =>
    ctx.log("relay_socket_error", { host_id: s.hostId, error: e.message }),
  );
  if (refused(ws, s)) return;
  const slow = ctx.unhelloed.size >= SOFT_UNHELLOED;
  if (slow)
    logLimited(ctx, "relay_hello_short_deadline", {
      peer: s.peer,
      unhelloed: ctx.unhelloed.size,
    });
  ctx.unhelloed.add(s);
  const raw = (frame) =>
    ws.readyState === ws.OPEN && ws.send(JSON.stringify(frame));
  // Answers stay in request order: while a durable push waits (s.tail), later answers queue behind it.
  const chain = (step) => {
    // A throwing step must not stall every later answer on this socket.
    const me = (s.tail ?? Promise.resolve()).then(step).catch((e) =>
      ctx.log("relay_answer_failed", {
        host_id: s.hostId,
        error: e?.message,
        stack: e?.stack,
      }),
    );
    s.tail = me;
    me.then(() => {
      if (s.tail === me) s.tail = null;
    });
  };
  s.send = (frame) => (s.tail ? chain(() => raw(frame)) : raw(frame));
  // Sends `frame` once `wait` resolves; a rejection runs onFail instead (the frame is never sent).
  s.sendAfter = (wait, frame, onFail) => {
    wait.catch(() => {}); // handled below, once the queue reaches it
    chain(() => wait.then(() => raw(frame), onFail));
  };
  s.close = () => setImmediate(() => ws.close(1000)); // lets the error frame flush first
  ws.on("pong", (data) => {
    s.lastSeen = ctx.clock.now();
    onPong(s, data);
  });
  ws.on("message", (data, isBinary) => {
    s.lastSeen = ctx.clock.now();
    if (isBinary) ws.close(1003);
    else onFrame(s, data);
  });
  ws.on("close", () => onClose(s));
  s.helloTimer = ctx.clock.setTimeout(
    () => {
      if (s.hostId || s.dead) return;
      ctx.log("relay_hello_timeout", { peer: s.peer });
      ws.terminate();
    },
    slow ? SHORT_HELLO_DEADLINE_MS : HELLO_DEADLINE_MS,
  );
  s.send({ t: "challenge", nonce: s.nonce });
  s.timer = ctx.clock.setTimeout(() => tick(s), PING_INTERVAL_MS);
}
