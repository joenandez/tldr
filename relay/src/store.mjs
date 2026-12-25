// SQLite store (node:sqlite): hosts, enroll tokens, mailbox, wake log, agent homes, channel leases.
import { DatabaseSync } from "node:sqlite";
import { startIdleCheckpoint } from "../../messaging/src/protocol/sqlite_idle_checkpoint.mjs";
import { SCHEMA, SCHEMA_VERSION, migrate } from "./schema.mjs";
import { epochsApi } from "./epochs.mjs";
import { homesApi } from "./homes.mjs";
import { hostsApi } from "./hosts.mjs";
import { leasesApi } from "./leases.mjs";
import { mailboxApi } from "./mailbox.mjs";
import { mailboxMetaApi } from "./mailbox_meta.mjs";
import { mailboxReadApi } from "./mailbox_read.mjs";
import { retireApi } from "./retire.mjs";
import { signedApi } from "./signed_hosts.mjs";

export { RelayError } from "./errors.mjs";

export function openStore(
  path,
  { clock = { now: Date.now }, key = null, log = null, idleCheckpoint } = {},
) {
  const db = new DatabaseSync(path);
  db.exec(
    "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON; PRAGMA secure_delete = ON;",
  );
  // log (the relay's `log(event, fields)`) opts in; short-lived CLI opens pass none. close() stops the timer.
  if (log)
    startIdleCheckpoint(db, path, {
      log: (level, { event, ...fields }) => log(event, { level, ...fields }),
      ...idleCheckpoint,
    });
  db.exec(SCHEMA);
  migrate(db);
  db.exec(`PRAGMA user_version = ${SCHEMA_VERSION}`);
  const iso = () => new Date(clock.now()).toISOString();
  // BEGIN IMMEDIATE: the CLI and the server may write the same file.
  const tx = (fn) => {
    db.exec("BEGIN IMMEDIATE");
    try {
      const r = fn();
      db.exec("COMMIT");
      return r;
    } catch (e) {
      db.exec("ROLLBACK");
      throw e;
    }
  };
  const epochs = epochsApi({ db });
  const ctx = { db, iso, tx, clock, key, nextEpoch: epochs.nextEpoch };
  const mailbox = mailboxApi(ctx);
  const meta = mailboxMetaApi(ctx);
  const retire = retireApi({ ...ctx, ...mailbox, ...meta });
  const hosts = hostsApi({ ...ctx, retireIn: retire.retireIn });
  return {
    epochFloor: epochs.epochFloor,
    ...hosts,
    ...signedApi({ ...ctx, retireIn: retire.retireIn, peersOf: hosts.peersOf }),
    ...homesApi(ctx),
    ...leasesApi(ctx),
    ...mailbox,
    ...meta,
    retire: retire.retire,
    ...mailboxReadApi(ctx),
    // Read-only look at a connection setting (the durability proof reads synchronous).
    pragma: (name) => db.prepare(`PRAGMA ${name.replace(/\W/g, "")}`).get(),
    close: () => db.close(),
  };
}
