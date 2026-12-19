/* eslint-disable no-await-in-loop -- ops ride the link one at a time by design */
// Relay calls of the agent home sync (acad-43): claim, release, and what each answer does to the state.
// `e` is { io, st }: the shared io (clock, log, files) and the sync's state.
import { judge } from "./relay_connector_homes_verdict.mjs";

export const UNKNOWN = "unknown_frame"; // an old relay's answer to a frame it does not know
const CHUNK = 100;

export function noteUnsupported({ io, st }) {
  if (st.unsupported) return;
  st.unsupported = true;
  io.ctx.log({
    event: "relay_homes_unsupported",
    status: "ok",
    result: {
      note: "the relay answered unknown_frame: an older relay; nothing is fenced",
    },
  });
}

function noteConflict({ io, st }, answer, held) {
  const key = `${answer.id}|${answer.uid}|${answer.epoch}`;
  if (held === null || st.conflicts.has(key)) return;
  st.conflicts.add(key);
  io.warn("relay_home_conflict", {
    agent_id: answer.id,
    relay_epoch: answer.epoch,
    max_mine_epoch: held,
  });
}

export function apply(e, agent, answer) {
  const { io, st } = e;
  const known = st.homes.get(agent.id);
  const prev = known?.uid === agent.uid ? known : null;
  const { entry, conflict } = judge(prev, answer);
  noteConflict(e, answer, conflict);
  if (prev?.verdict !== entry.verdict)
    io.ctx.log({
      event: "relay_home_verdict",
      status: "ok",
      result: {
        agent_id: agent.id,
        verdict: entry.verdict,
        epoch: answer.epoch,
      },
    });
  st.homes.set(agent.id, entry);
}

function afterRelease(e, h, r) {
  if (r.code === UNKNOWN) noteUnsupported(e);
  else if (!r.ok)
    e.io.once("relay_home_op_failed", `release|${r.code}`, {
      op: "home.release",
      code: r.code,
    });
  else {
    e.st.homes.delete(h.id);
    e.io.ctx.log({
      event: "relay_home_release_ack",
      status: "ok",
      params: { agent_id: h.id },
    });
  }
}

// Still named by a raw entry of agents.json (valid or not): not deleted, whatever the tombstone says.
const named = (raw, t) =>
  raw.some(
    (r) => r.id === t.id && (r.uid === t.uid || typeof r.uid !== "string"),
  );

// Release ONLY by tombstone: Academy lists {id, uid} in "released" when it deletes an agent. An id that is
// merely missing from agents.json (a glitch, an empty list, an invalid entry) keeps its home and verdict.
export async function release(e) {
  const { st } = e;
  for (const t of st.released) {
    if (st.unsupported) return;
    const held = st.homes.get(t.id);
    if (held?.uid === t.uid && !named(st.raw, t))
      afterRelease(
        e,
        t,
        await e.io.ctx.link.homeRelease({ ...t, epoch: held.epoch }),
      );
  }
}

async function claimChunk(e, chunk) {
  const r = await e.io.ctx.link.homeClaim(
    chunk.map(({ id, uid }) => ({ id, uid })),
  );
  if (r.ok)
    for (const a of chunk) {
      const answer = r.homes.find((h) => h.id === a.id && h.uid === a.uid);
      if (answer) apply(e, a, answer);
    }
  else if (r.code === UNKNOWN) noteUnsupported(e);
  else e.io.warn("relay_home_op_failed", { op: "home.claim", code: r.code });
  return r.ok || r.code === UNKNOWN; // an old relay's answer is an answer
}

// Not claimed: a stamp naming another host (already the answer), and a fenced:true entry (a healed copy
// Academy keeps under the id: claiming would take the home with a stale uid). Its verdict stays as it is.
export async function claim(e) {
  const { hostId } = e.io.ctx;
  const list = e.st.agents.filter(
    (a) => !a.fenced && (a.stamped_host === null || a.stamped_host === hostId),
  );
  for (let i = 0; i < list.length && !e.st.unsupported; i += CHUNK)
    if (!(await claimChunk(e, list.slice(i, i + CHUNK)))) return false;
  return true;
}
