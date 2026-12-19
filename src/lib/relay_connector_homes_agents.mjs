// Agent homes (acad-43): claim the host's agents at the relay, keep a verdict per agent, release the home
// of a deleted agent, and write R/homes.json (contract in the acad-43 notes). State lives in `st`.
import { claim, release } from "./relay_connector_homes_agent_ops.mjs";
import { readOwnFile } from "./relay_connector_homes_files.mjs";
import { homesBody, loadHomes } from "./relay_connector_homes_verdict.mjs";

const CLAIM_MS = 30_000;

// null: no claim cycle ran. Otherwise whether the relay answered every claim of the cycle.
async function sync(e, t, changed) {
  const { io, st } = e;
  if (st.unsupported) return null;
  await release(e);
  const due = changed || t - st.lastClaim >= io.cfg("homeClaimMs", CLAIM_MS);
  if (!due || st.unsupported) return null;
  st.lastClaim = t;
  st.lastClaimOk = st.agents ? await claim(e) : true; // a cold host has nothing to claim
  return st.lastClaimOk;
}

function relayState(st, connected) {
  if (!connected) return "down";
  if (st.unsupported) return "unsupported";
  return st.lastClaimOk === false ? "error" : "ok";
}

// updated_at is the connector's "I am live and the relay answered" stamp: it moves only after a successful
// claim cycle, or when the state written is a confirmed down / unsupported (Academy reads down and error as
// "not live, do not wait"). A failed cycle (relay "error") leaves it where it was.
function flush({ io, st }, connected, claimed) {
  if (!st.agents && st.lastClaimOk === null) return; // a cold host that never connected has nothing to say
  const relay = relayState(st, connected);
  const body = homesBody({
    homes: st.homes,
    agents: st.agents,
    hostId: io.ctx.hostId,
    relay,
    lastClaimOk: st.lastClaimOk === true,
  });
  const text = JSON.stringify(body);
  if (claimed !== true && text === st.lastText) return;
  const confirmed = relay === "down" || relay === "unsupported";
  if (claimed === true || confirmed || st.updatedAt === null)
    st.updatedAt = new Date(io.now()).toISOString();
  st.lastText = io.write("homes.json", { ...body, updated_at: st.updatedAt })
    ? text
    : null; // a failed write is retried next tick
}

export function createAgentHomes(io) {
  const file = readOwnFile(io.dir, "homes.json");
  const st = {
    homes: loadHomes(file), // id -> { uid, epoch, max_mine, verdict }: the relay's word, kept across restarts
    conflicts: new Set(),
    agents: null, // the last good agents.json list
    released: [], // its tombstones: {id, uid} Academy deleted
    raw: [], // every raw entry with a string id
    lastClaim: -Infinity,
    lastClaimOk: null, // null until the first claim cycle of this run
    updatedAt: null,
    unsupported: false,
    lastText: null,
  };
  const e = { io, st };
  return {
    setAgents: (input) =>
      Object.assign(st, {
        agents: input.agents,
        released: input.released,
        raw: input.raw,
      }),
    releasePending: () => release(e),
    // A new link: ask again, the relay may have been replaced or upgraded.
    reset: () =>
      Object.assign(st, { unsupported: false, lastClaim: -Infinity }),
    sync: (t, changed) => sync(e, t, changed),
    flush: (connected, force) => flush(e, connected, force),
  };
}
