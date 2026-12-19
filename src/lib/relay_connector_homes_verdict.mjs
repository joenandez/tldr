// Pure rules of the agent home sync (acad-43): what a relay answer means, which homes are stale, and the
// shape of R/homes.json. The relay says who holds an (id, uid) at which epoch; this host's own history
// (max_mine_epoch) decides whether an "elsewhere" fences it or is relay data loss.

export const VERDICTS = new Set([
  "mine",
  "elsewhere",
  "unsupported",
  "pending",
]);
const higher = (a, b) => (a === null ? b : Math.max(a, b));

// prev: this host's entry for the same (id, uid) or null. answer: {uid, mine, epoch}.
// max_mine comes only from mine answers this connector received: a stamp in agents.json is never a floor.
export function judge(prev, answer) {
  const known = prev?.max_mine ?? null;
  const lost = !answer.mine && known !== null && answer.epoch <= known;
  return {
    entry: {
      uid: answer.uid,
      epoch: Math.max(prev?.epoch ?? 0, answer.epoch),
      max_mine: answer.mine ? higher(known, answer.epoch) : known,
      verdict: answer.mine || lost ? "mine" : "elsewhere",
    },
    conflict: lost ? known : null, // relay db loss or restore: we held a higher epoch
  };
}

const listed = (h) => ({
  verdict: h.verdict,
  uid: h.uid,
  epoch: h.epoch,
  max_mine_epoch: h.max_mine,
});

// The entry for a listed agent. A stamp naming another host is the answer, offline.
export function entryFor(a, known, { hostId, unsupported }) {
  const prev = known?.uid === a.uid ? known : null;
  const stamped = a.stamped_host !== null && a.stamped_host !== hostId;
  let verdict = prev?.verdict ?? "pending";
  if (stamped) verdict = "elsewhere";
  else if (unsupported) verdict = "unsupported";
  return {
    ...listed({ uid: a.uid, epoch: 0, max_mine: null, ...prev, verdict }),
  };
}

// `homes`: id -> the relay's word; `agents`: the list in agents.json (null: none read yet). Every home this
// host knows stays listed, whatever agents.json says now: an id that is missing keeps its last verdict, and
// a tombstoned one stays until its release is acknowledged (Academy keeps the tombstone while it is listed).
export function homesBody({ homes, agents, hostId, relay, lastClaimOk }) {
  const out = {};
  for (const [id, h] of homes) out[id] = listed(h);
  for (const a of agents ?? [])
    out[a.id] = entryFor(a, homes.get(a.id), {
      hostId,
      unsupported: relay === "unsupported",
    });
  return {
    v: 1,
    host_id: hostId,
    relay,
    last_claim_ok: lastClaimOk,
    homes: out,
  };
}

// The persisted half of homes.json, read back at start: epochs and max_mine_epoch. The verdict is "pending"
// until the first claim answer of this run (acad-43 review 1).
export function loadHomes(file) {
  const homes = new Map();
  for (const [id, h] of Object.entries(file?.homes ?? {}))
    if (VERDICTS.has(h?.verdict) && typeof h.uid === "string")
      homes.set(id, {
        uid: h.uid,
        epoch: Number.isSafeInteger(h.epoch) ? h.epoch : 0,
        max_mine: Number.isSafeInteger(h.max_mine_epoch)
          ? h.max_mine_epoch
          : null,
        verdict: "pending",
      });
  return homes;
}
