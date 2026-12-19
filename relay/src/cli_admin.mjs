// Offline admin commands: token create, hosts list|revoke|wake, homes list (read-only). They write the
// same SQLite file the server uses; the server notices within a few seconds.
import { chmodSync, rmSync, writeFileSync } from "node:fs";
import { openStore } from "./store.mjs";

const out = (obj) => process.stdout.write(`${JSON.stringify(obj)}\n`);
const usage = (msg) => Object.assign(new Error(msg), { exitCode: 2 });

function need(opts, name) {
  if (!opts[name]) throw usage(`--${name} is required`);
  return opts[name];
}

function hostOrThrow(store, ref) {
  const h = ref ? store.findHost(ref) : null;
  if (!h)
    throw Object.assign(new Error(`no such host: ${ref}`), { exitCode: 1 });
  return h;
}

export function tokenCreate(opts) {
  const store = openStore(need(opts, "db"));
  const file = need(opts, "out");
  const replaces = opts.replaces
    ? hostOrThrow(store, opts.replaces).host_id
    : null;
  const token = store.createToken({ label: need(opts, "label"), replaces });
  rmSync(file, { force: true });
  writeFileSync(file, `${token}\n`, { flag: "wx", mode: 0o600 });
  chmodSync(file, 0o600);
  out({
    event: "token_created",
    label: opts.label,
    ...(replaces && { replaces }),
    out: file,
    ttl_s: 3600,
  });
}

export function hostsList(opts) {
  const store = openStore(need(opts, "db"));
  const cols = [
    "host_id",
    "label",
    "created_at",
    "last_seen_at",
    "revoked_at",
    "conflict_at",
    "conflict_reason",
    "wake_state",
    "wake_reason",
    "pending",
    "quarantined",
  ];
  process.stdout.write(`${cols.join("\t")}\n`);
  for (const h of store.listHosts()) {
    const row = {
      ...h,
      pending: store.pending(h.host_id).count,
      quarantined: store.quarantinedCount(h.host_id),
    };
    process.stdout.write(`${cols.map((c) => row[c] ?? "-").join("\t")}\n`);
  }
}

export function hostsRevoke(opts, ref) {
  const store = openStore(need(opts, "db"));
  const h = hostOrThrow(store, ref);
  // acad-110: queued mail fails back to its senders (they see it on their next pull).
  const senders = store.retire(h.host_id, { code: "host_revoked" });
  out({
    event: "host_revoked",
    host_id: h.host_id,
    label: h.label,
    failed_back_to: senders.length,
  });
}

export function hostsWake(opts, ref) {
  const store = openStore(need(opts, "db"));
  const h = hostOrThrow(store, ref);
  store.setWake(h.host_id, {
    state: "in_flight",
    attempts: 0,
    next_at: new Date().toISOString(),
    reason: null,
  });
  out({ event: "host_wake_requested", host_id: h.host_id, label: h.label });
}

export function homesList(opts) {
  const store = openStore(need(opts, "db"));
  const cols = [
    "agent_id",
    "uid",
    "home_host",
    "home_label",
    "state",
    "epoch",
    "updated_at",
  ];
  process.stdout.write(`${cols.join("\t")}\n`);
  for (const h of store.listHomes())
    process.stdout.write(`${cols.map((c) => h[c] ?? "-").join("\t")}\n`);
}
