// File side of the connector's home and lease sync (acad-43 contract): reads R/agents.json (Academy) and
// R/channels.json (the tldr daemon), writes R/homes.json and R/leases.json atomically, 0600.
// R = <state root>/relay/. A file that is missing is "nothing to say"; a broken one is reported, never trusted.
import fs from "node:fs";
import path from "node:path";

import {
  relayDir,
  writeDurableFile,
} from "../../messaging/src/protocol/relay_host.mjs";
import {
  isAgentId,
  isAgentUid,
  isChannelKey,
  isHostId,
} from "../../messaging/src/protocol/relay_wire.mjs";

const readText = (file) => {
  try {
    return fs.readFileSync(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
};

// { status: 'missing' | 'ok' | 'bad', text, items, error?, skipped }
function readList(file, field, valid) {
  let text;
  try {
    text = readText(file);
    if (text === null)
      return { status: "missing", text, items: [], skipped: 0 };
    const doc = JSON.parse(text);
    if (doc?.v !== 1 || !Array.isArray(doc[field]))
      throw new Error(`expected {"v":1,"${field}":[...]}`);
    const items = doc[field].filter(valid);
    return {
      status: "ok",
      text,
      doc,
      items,
      skipped: doc[field].length - items.length,
    };
  } catch (error) {
    return {
      status: "bad",
      text: text ?? null,
      items: [],
      error: error.message,
      skipped: 0,
    };
  }
}

const absent = (v) => v === undefined || v === null;
const validAgent = (a) =>
  isAgentId(a?.id) &&
  isAgentUid(a?.uid) &&
  (absent(a.stamped_host) || isHostId(a.stamped_host)) &&
  (absent(a.stamped_epoch) || Number.isSafeInteger(a.stamped_epoch));

const isRelayPair = (t) => isAgentId(t?.id) && isAgentUid(t?.uid);

// agents.json: the valid entries (one per id, the first wins), the tombstones in "released", and `raw`:
// every entry that carries a string id, valid or not, so a glitch cannot make a live agent look deleted.
export function readAgentsFile(dir) {
  const r = readList(path.join(dir, "agents.json"), "agents", validAgent);
  if (r.status !== "ok") return r;
  const items = r.items.filter(
    (a, i) => r.items.findIndex((b) => b.id === a.id) === i,
  );
  const released = Array.isArray(r.doc.released)
    ? r.doc.released.filter(isRelayPair)
    : [];
  const raw = r.doc.agents
    .filter((a) => typeof a?.id === "string")
    .map((a) => ({ id: a.id, uid: a.uid }));
  return {
    ...r,
    items,
    duplicates: r.items.length - items.length,
    released,
    raw,
  };
}
export const readChannelsFile = (dir) =>
  readList(path.join(dir, "channels.json"), "channels", isChannelKey);

// A previous run's homes.json / leases.json, or null: the persisted max_mine_epoch, epoch and lease_seen.
export function readOwnFile(dir, name) {
  try {
    const doc = JSON.parse(readText(path.join(dir, name)) ?? "null");
    return doc?.v === 1 ? doc : null;
  } catch {
    return null;
  }
}

// Durable tmp + rename, owner-only. Throws; the caller logs.
export function writeOwnFile(dir, name, value) {
  writeDurableFile(path.join(dir, name), `${JSON.stringify(value)}\n`);
}

// What the home and lease syncs share: the relay dir, the clock, config, and warnings that are reported once.
export function makeIo(ctx) {
  const dir = relayDir(ctx.stateRoot);
  const reported = new Set();
  const warn = (event, result) => ctx.log({ event, status: "warn", result });
  return {
    ctx,
    dir,
    warn,
    now: () => (ctx.now ?? Date.now)(),
    cfg: (name, fallback) => ctx.config?.[name] ?? fallback,
    once(event, key, result) {
      if (reported.has(`${event}|${key}`)) return;
      reported.add(`${event}|${key}`);
      warn(event, result);
    },
    // false (and one warning per cause) when the file cannot be written; the caller retries next tick.
    write(name, value) {
      try {
        writeOwnFile(dir, name, value);
        return true;
      } catch (error) {
        this.once("relay_homes_file_error", `${name}|${error.code}`, {
          file: name,
          code: error.code,
          message: error.message,
        });
        return false;
      }
    },
  };
}

// Re-reads agents.json and channels.json. A broken file is reported once and the last good list stays.
// `seen` holds the text last applied; returns which inputs changed. `sinks` takes the new lists.
export function readInputs(io, seen, sinks) {
  const a = readAgentsFile(io.dir);
  const c = readChannelsFile(io.dir);
  for (const [name, r] of [
    ["agents.json", a],
    ["channels.json", c],
  ]) {
    if (r.status === "bad")
      io.once("relay_homes_file_error", `${name}|${r.text}`, {
        file: name,
        message: r.error,
      });
    if (r.skipped > 0)
      io.once("relay_homes_file_error", `${name}|skip|${r.text}`, {
        file: name,
        skipped: r.skipped,
      });
  }
  const changed = {
    agents: a.status === "ok" && a.text !== seen.agents,
    channels: c.status === "ok" && c.text !== seen.channels,
  };
  if (a.duplicates > 0)
    io.once("relay_homes_file_error", `agents.json|dup|${a.text}`, {
      file: "agents.json",
      duplicate_ids: a.duplicates,
    });
  if (a.status === "ok") {
    seen.agents = a.text;
    sinks.agents({
      agents: a.items.map((x) => ({
        ...x,
        stamped_host: x.stamped_host ?? null,
        stamped_epoch: x.stamped_epoch ?? null,
      })),
      released: a.released,
      raw: a.raw,
    });
  }
  if (c.status === "ok") {
    seen.channels = c.text;
    sinks.channels(c.items);
  }
  return changed;
}
