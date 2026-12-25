// The hello step of a session: verify, then admit, refuse, replace a stale socket, or tell a reconnect from a
// clone (probe.mjs). One live socket per host.
import { liveVerdict, verifyHello } from "./auth.mjs";
import { noteSupersession } from "./flap.mjs";
import { probe } from "./probe.mjs";

export function welcomeFrame(ctx, h) {
  return {
    t: "welcome",
    host_id: h.host_id,
    label: h.label,
    peers: ctx.store.peersOf(h.host_id),
    acked_seq: h.acked_seq,
    head_seq: ctx.store.head(h.host_id),
    ...(h.conflict_at ? { conflict: true } : {}),
  };
}

export function refuse(s, code, claimed) {
  s.send({ t: "error", code });
  s.close();
  s.ctx.log("relay_auth_failed", {
    code,
    claimed_host: String(claimed).slice(0, 40),
    peer: s.peer,
  });
}

function duplicate(s, cur, h) {
  const { ctx } = s;
  ctx.store.setConflict(h.host_id);
  ctx.log("relay_host_duplicate", {
    host_id: h.host_id,
    live_peer: cur.peer,
    refused_peer: s.peer,
  });
  refuse(s, "duplicate_host", h.host_id);
  cur.send(welcomeFrame(ctx, ctx.store.getHost(h.host_id))); // tells the live socket conflict:true
}

function admit(s, h) {
  const { ctx } = s;
  s.hostId = h.host_id;
  ctx.unhelloed.delete(s);
  ctx.hub.live.set(h.host_id, s);
  ctx.waker.onConnect(h.host_id);
  ctx.store.touchSeen(h.host_id);
  s.send(welcomeFrame(ctx, h));
  ctx.log("relay_connect", {
    host_id: h.host_id,
    label: h.label,
    peer: s.peer,
    status: "ok",
  });
}

const claimsOf = (s, f) => {
  try {
    return s.ctx.issuers.verifyToken(f.token ?? "");
  } catch {
    return null;
  }
};

// A host enrolled by a signed issuer must present a live token for its own subject.
function tokenRefusal(h, s, f) {
  const c = claimsOf(s, f);
  const code = s.ctx.store.acceptToken(h, c);
  if (!code) s.tokenIat = c.iat;
  return code;
}

function helloRefusal(h, s, f) {
  if (!h || !verifyHello(h, s.nonce, f.sig)) return "auth_failed";
  if (h.revoked_at) return "revoked";
  return h.issuer ? tokenRefusal(h, s, f) : null;
}

// Why a live socket must go now: its host was retired, or its token was revoked since hello.
export function staleCode(s) {
  const h = s.ctx.store.getHost(s.hostId);
  if (h?.revoked_at) return "revoked";
  const dead =
    h?.issuer && s.ctx.store.tokenRevoked(h.issuer, h.subject, s.tokenIat);
  return dead ? "token_revoked" : null;
}

function replaceStale(cur, s, h) {
  s.ctx.log("relay_host_reconnected", {
    host_id: h.host_id,
    old_peer: cur.peer,
    new_peer: s.peer,
  });
  cur.replaced = true;
  s.ctx.hub.live.delete(h.host_id);
  cur.close();
}

// The probe of the live socket is over: decide the newcomer.
function afterProbe({ s, f, cur }, outcome) {
  const { ctx } = s;
  const h = ctx.store.getHost(f.host_id);
  if (h?.revoked_at) refuse(s, "revoked", f.host_id);
  else if (outcome === "echo")
    duplicate(s, cur, h); // two live sockets, both answering: a clone
  else if (ctx.hub.live.get(f.host_id) === cur) {
    replaceStale(cur, s, h); // no echo within the deadline: the old socket is dead to us
    noteSupersession(ctx, h.host_id);
    admit(s, ctx.store.getHost(h.host_id)); // read again: a flapping flag shows in this welcome
  } else if (ctx.hub.live.has(f.host_id))
    onHello(s, f); // another socket took the identity meanwhile
  else admit(s, h); // the old socket closed
}

function probeThenDecide(s, f, cur) {
  const { ctx } = s;
  s.pending = true;
  ctx.clock.clearTimeout(s.helloTimer); // the probe's own deadline bounds the wait
  ctx.log("relay_hello_probe", {
    host_id: f.host_id,
    live_peer: cur.peer,
    peer: s.peer,
  });
  probe(s, cur, (outcome) => {
    s.pending = false;
    afterProbe({ s, f, cur }, outcome);
  });
}

export function onHello(s, f) {
  const { ctx } = s;
  if (s.pending) {
    refuse(s, "auth_failed", f.host_id); // a second hello while the first is decided
    return;
  }
  const h = ctx.store.getHost(f.host_id);
  const code = helloRefusal(h, s, f);
  const cur = h && ctx.hub.live.get(h.host_id);
  const verdict = code ?? liveVerdict(cur, ctx.clock.now());
  if (code) refuse(s, code, f.host_id);
  else if (verdict === "duplicate") probeThenDecide(s, f, cur);
  else {
    if (verdict === "replace") replaceStale(cur, s, h);
    admit(s, h);
  }
}
