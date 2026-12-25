// Post-auth handlers for the home and lease request/answer frames: home.claim|release -> home.status,
// lease.acquire|renew|release -> lease.status. Answers only; the relay never sends these unasked.
// The uid is a secret-ish pin: it is never logged.
const wire = ({ id, uid, mine, epoch }) => ({ id, uid, mine, epoch });

// Logs a new pin, or an elsewhere that changed (owner or epoch); returns whether it was news.
function noteAnswer(s, a) {
  const { ctx } = s;
  const key = `${a.id}|${s.hostId}`;
  if (a.mine) ctx.homeElsewhere.delete(key);
  const seen = `${a.home_host}|${a.epoch}`;
  if (!a.inserted && (a.mine || ctx.homeElsewhere.get(key) === seen))
    return false;
  if (a.inserted)
    ctx.log("relay_home_claim", {
      host_id: s.hostId,
      agent_id: a.id,
      epoch: a.epoch,
      status: "pinned",
    });
  else {
    ctx.homeElsewhere.set(key, seen);
    ctx.log("relay_home_elsewhere", {
      host_id: s.hostId,
      agent_id: a.id,
      home_host: a.home_host,
      epoch: a.epoch,
    });
  }
  return true;
}

export function onHomeClaim(s, f) {
  const { ctx } = s;
  const t0 = ctx.clock.now();
  const answers = ctx.store.claimHomes(s.hostId, f.agents);
  s.send({ t: "home.status", homes: answers.map(wire) });
  const news = answers.filter((a) => noteAnswer(s, a));
  // A steady 30 s claim of unchanged homes is not worth a line each.
  if (news.length > 0)
    ctx.log("relay_home_claim_done", {
      host_id: s.hostId,
      count: answers.length,
      latency_ms: ctx.clock.now() - t0,
    });
}

export function onHomeRelease(s, f) {
  const { ctx } = s;
  const r = ctx.store.releaseHome(s.hostId, f);
  s.send({
    t: "home.status",
    homes: [{ id: f.id, uid: f.uid, mine: false, epoch: r.epoch }],
  });
  // A refusal (not the home, wrong uid) is not a release: it logs at warn under its own name.
  ctx.log(r.released ? "relay_home_released" : "relay_home_release_refused", {
    host_id: s.hostId,
    agent_id: f.id,
  });
}

function logLease(s, key, r) {
  const { ctx } = s;
  const host = s.hostId;
  const denied = ctx.leaseDenied;
  if (!r.held) {
    // The connector retries every 10 s: one line per (key, host, owner epoch).
    if (denied.get(`${key}|${host}`) === r.epoch) return;
    denied.set(`${key}|${host}`, r.epoch);
    ctx.log("relay_lease_denied", {
      host_id: host,
      channel_key: key,
      owner: r.owner,
      retry_ms: r.ttl_ms,
    });
    return;
  }
  denied.delete(`${key}|${host}`);
  if (!r.fresh) return; // a renewal
  if (r.expired)
    ctx.log("relay_lease_expired", {
      channel_key: key,
      previous_owner: r.taken_from,
    });
  ctx.log("relay_lease_granted", {
    host_id: host,
    channel_key: key,
    epoch: r.epoch,
  });
}

const leaseOp = (op) => (s, f) => {
  const { ctx } = s;
  const r = ctx.store[op](s.hostId, f.channel_key);
  s.send({
    t: "lease.status",
    channel_key: f.channel_key,
    held: r.held,
    epoch: r.epoch,
    ttl_ms: r.ttl_ms,
  });
  if (op === "releaseLease")
    ctx.log("relay_lease_released", {
      host_id: s.hostId,
      channel_key: f.channel_key,
      released: r.released,
    });
  else logLease(s, f.channel_key, r);
};

export const HOME_HANDLERS = {
  "home.claim": onHomeClaim,
  "home.release": onHomeRelease,
  "lease.acquire": leaseOp("acquireLease"),
  "lease.renew": leaseOp("renewLease"),
  "lease.release": leaseOp("releaseLease"),
};
