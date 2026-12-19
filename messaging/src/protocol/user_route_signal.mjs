// The user-route delivery signal (user priority lane, ac-jfv.74.1).
//
// Whenever the daemon inserts a delivery on a channel route (a user-facing one; agent-to-agent
// deliveries have no route), it appends an ISO timestamp and a newline to
// `<state_root>/signals/user-route-delivery`. The agent daemon's tier 0 and tier 1 consumers poll
// that file's stat key (mtime, size, inode) instead of asking the daemon, so an idle lane costs
// one stat. Appending grows the size on every write, so a poll sees a move even when the file
// system's timestamp granule repeats; nothing reads the content. Past USER_ROUTE_SIGNAL_MAX_BYTES
// the file is replaced (temp + rename) by one fresh line, which is a move too. A protocol-layer
// module so both sides import the one path: node builtins only.
//
// Like refreshSessionWatermark (daemon/ops/message_shared.mjs) the write is a best-effort hint
// outside the durability contract: the delivery row is authoritative, and a failed write logs a
// warning and never fails or rolls back the commit.

import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";

export const USER_ROUTE_SIGNAL_RELATIVE_PATH = path.join(
  "signals",
  "user-route-delivery",
);

// shortcut: a fixed cap; a repeat of one stat key would need thousands of writes inside one mtime granule.
export const USER_ROUTE_SIGNAL_MAX_BYTES = 64 * 1024;

export function userRouteSignalPath(stateRoot) {
  return path.join(stateRoot, USER_ROUTE_SIGNAL_RELATIVE_PATH);
}

// shortcut: a per-database registry, so the five delivery-insert call sites (and any future one)
// need no state-root plumbing; upgrade to an explicit parameter if a second state root ever shares one db handle.
const signalTargets = new WeakMap();

/** Called once per daemon (and per test world) with the db handle its inserts go through. */
export function registerUserRouteSignal(db, { stateRoot, logger }) {
  signalTargets.set(db, { stateRoot, logger });
}

const sizeOf = (file) => {
  try {
    return fs.statSync(file).size;
  } catch {
    return 0;
  }
};

/** Marks that a user-route delivery was just inserted through `db`. A no-op when none is registered. */
export function signalUserRouteDelivery(db) {
  const target = signalTargets.get(db);
  if (!target?.stateRoot) return;
  const file = userRouteSignalPath(target.stateRoot);
  const tmp = `${file}.${process.pid}.${randomUUID()}.tmp`;
  const line = `${new Date().toISOString()}\n`;
  try {
    fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
    if (sizeOf(file) < USER_ROUTE_SIGNAL_MAX_BYTES) {
      fs.appendFileSync(file, line, { mode: 0o600 });
    } else {
      fs.writeFileSync(tmp, line, { mode: 0o600 });
      fs.renameSync(tmp, file);
    }
  } catch (err) {
    try {
      fs.unlinkSync(tmp);
    } catch {
      // no temp file to remove (the write never got that far)
    }
    target.logger?.warn({
      event: "user_route_signal_write_failed",
      path: file,
      error: err.message,
    });
  }
}
