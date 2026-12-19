// The connector's home and lease sync (acad-43), one tick per session loop turn:
//  - claim the host's agents (R/agents.json) on connect, every 30 s, and when the file changes;
//  - renew the channel leases (R/channels.json) every 10 s;
//  - write R/homes.json and R/leases.json for Academy and the tldr daemon.
// Host identity is ONLY ctx.hostId (the relay-minted id in R/host.json): never a machine name, network
// address or machine id. Ops ride the link one at a time. An old relay answers rejected{unknown_frame}:
// that is "unsupported", remembered for this connection, with the link left up.
import fs from "node:fs";

import { createAgentHomes } from "./relay_connector_homes_agents.mjs";
import { makeIo, readInputs } from "./relay_connector_homes_files.mjs";
import { createLeases } from "./relay_connector_homes_leases.mjs";

const SHUTDOWN_MS = 2_000;
const WATCHED = new Set(["agents.json", "channels.json"]);

// fs.watch wakes the session loop at once; the 2 s tick is the fallback. Returns the watcher or null.
function watchInputs(io) {
  try {
    const w = fs.watch(io.dir, { persistent: false }, (_event, name) => {
      if (WATCHED.has(name)) io.ctx.waker?.wake();
    });
    w.on("error", (error) => {
      io.once("relay_homes_watch_failed", "error", { message: error.message });
      w.close();
    });
    return w;
  } catch (error) {
    io.warn("relay_homes_watch_failed", { message: error.message });
    return null;
  }
}

export function createHomes(ctx) {
  const io = makeIo(ctx);
  const agents = createAgentHomes(io);
  const leases = createLeases(io);
  const sinks = { agents: agents.setAgents, channels: leases.setChannels };
  const seen = { agents: undefined, channels: undefined };
  const state = { connected: false };
  const watcher = watchInputs(io);

  return {
    async tick() {
      if (!state.connected || !ctx.link.connected) return;
      const t = io.now();
      const changed = readInputs(io, seen, sinks);
      const claimed = await agents.sync(t, changed.agents);
      const renewed = await leases.sync(t, changed.channels);
      agents.flush(true, claimed);
      leases.flush(renewed);
    },
    // A new link: ask again, the relay may have been replaced or upgraded.
    onConnect() {
      state.connected = true;
      agents.reset();
      leases.reset();
    },
    // The link is gone: verdicts stay, the file says the relay is down. Leases lapse by their valid_until.
    markDown() {
      state.connected = false;
      readInputs(io, seen, sinks);
      agents.flush(false, false);
    },
    // Before the link closes: give the channel leases back, then send tombstone releases still pending.
    async shutdown() {
      const live = state.connected && Boolean(ctx.link?.connected);
      await leases.shutdown(live);
      if (!live) return;
      readInputs(io, seen, sinks);
      const timer = new Promise((resolve) =>
        setTimeout(resolve, SHUTDOWN_MS).unref(),
      );
      await Promise.race([agents.releasePending().catch(() => {}), timer]);
    },
    close: () => watcher?.close(),
  };
}
