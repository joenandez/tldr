// Host identity files for cross-host messaging (docs/cross-host.md).
// Under <state-root>/relay/, not the daemon DB: state.export/import must not
// clone an identity. All files 0600, dir 0700. The relay mints host_id.

import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  sign,
} from "node:crypto";
import fs from "node:fs";
import path from "node:path";

import { isHostId } from "./relay_wire.mjs";

export const relayDir = (stateRoot) => path.join(stateRoot, "relay");
const fileIn = (stateRoot, name) => path.join(relayDir(stateRoot), name);

// tmp + fsync(tmp) + rename + fsync(dir), owner-only: a power cut or a VM pause right after the write cannot
// lose it (a rename alone can). Throws and leaves no tmp; the directory fsync is best effort (some
// filesystems refuse to open a directory). `io` is injectable for tests.
export function writeDurableFile(target, text, io = fs) {
  const tmp = `${target}.${process.pid}.tmp`;
  try {
    const fd = io.openSync(tmp, "w", 0o600);
    try {
      io.writeFileSync(fd, text);
      io.fsyncSync(fd);
    } finally {
      io.closeSync(fd);
    }
    io.renameSync(tmp, target);
  } catch (error) {
    io.rmSync(tmp, { force: true });
    throw error;
  }
  try {
    const dirFd = io.openSync(path.dirname(target), "r");
    try {
      io.fsyncSync(dirFd);
    } finally {
      io.closeSync(dirFd);
    }
  } catch {
    // shortcut: the rename is atomic but maybe not yet durable on such a filesystem; no better call exists.
  }
}

function writePrivate(stateRoot, name, text) {
  fs.mkdirSync(relayDir(stateRoot), { recursive: true, mode: 0o700 });
  fs.chmodSync(relayDir(stateRoot), 0o700);
  writeDurableFile(fileIn(stateRoot, name), text);
}

function readJson(stateRoot, name) {
  let text;
  try {
    text = fs.readFileSync(fileIn(stateRoot, name), "utf8");
  } catch (err) {
    if (err.code === "ENOENT") return null;
    throw err;
  }
  try {
    return JSON.parse(text);
  } catch (err) {
    throw new Error(
      `${fileIn(stateRoot, name)} is not valid JSON: ${err.message}; re-run "relay enroll --force"`,
    );
  }
}

const urlError = (message) =>
  Object.assign(new Error(message), { code: "usage_error" });

// Plain http only to loopback: the enroll token travels in the request.
export function normalizeRelayUrl(value) {
  let url;
  try {
    url = new URL(value);
  } catch {
    throw urlError(`--relay is not a URL: ${value}`);
  }
  const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
  if (url.protocol !== "https:" && !(url.protocol === "http:" && loopback))
    throw urlError("--relay must be https (http only for loopback)");
  if (url.username || url.password)
    throw urlError("--relay must not carry credentials");
  return `${url.origin}${url.pathname.replace(/\/+$/, "")}`;
}

export const RELAY_AUTHORITY = "relay";
// Authority-scoped grants merge into the agent app; consume_outbound_requests is unscoped (delivery_claim.mjs).
export const RELAY_GRANTS = [
  { permission: "register_endpoints", allowed_authorities: [RELAY_AUTHORITY] },
  { permission: "send_as_principal", allowed_authorities: [RELAY_AUTHORITY] },
  { permission: "consume_outbound_requests" },
];

// Cheap existsSync for the bootstrap path: an enrolled machine keeps its relay grants.
export const relayGrantsFor = (stateRoot) =>
  fs.existsSync(fileIn(stateRoot, "host.json")) ? RELAY_GRANTS : [];

// Union required grants into the existing ones; null when nothing changes.
export function mergeRelayGrants(existing) {
  const out = existing.map((g) => ({ ...g }));
  let changed = false;
  for (const need of RELAY_GRANTS) {
    const have = out.find((g) => g.permission === need.permission);
    if (!have) {
      out.push({ ...need });
      changed = true;
    } else if (
      need.allowed_authorities &&
      !have.allowed_authorities?.includes(RELAY_AUTHORITY)
    ) {
      have.allowed_authorities = [
        ...(have.allowed_authorities ?? []),
        RELAY_AUTHORITY,
      ].sort();
      changed = true;
    }
  }
  return changed ? out : null;
}

// null when this install is not enrolled (the only signal other code keys on).
export function readHost(stateRoot) {
  const host = readJson(stateRoot, "host.json");
  if (host === null) return null;
  let relayUrl = null;
  try {
    relayUrl = normalizeRelayUrl(host?.relay_url);
  } catch {
    // falls through to the malformed error below
  }
  if (!isHostId(host?.host_id) || typeof host.label !== "string" || !relayUrl) {
    throw new Error(
      `${fileIn(stateRoot, "host.json")} is malformed; re-run "relay enroll --force"`,
    );
  }
  return { ...host, relay_url: relayUrl };
}

export const writeHost = (stateRoot, host) =>
  writePrivate(stateRoot, "host.json", `${JSON.stringify(host, null, 2)}\n`);

export const readPeers = (stateRoot) => {
  const peers = readJson(stateRoot, "peers.json");
  return Array.isArray(peers) ? peers : [];
};
export const writePeers = (stateRoot, peers) =>
  writePrivate(stateRoot, "peers.json", `${JSON.stringify(peers, null, 2)}\n`);

const fingerprintOf = (publicKey) =>
  createHash("sha256")
    .update(publicKey.export({ type: "spki", format: "der" }))
    .digest("hex");

// publicKey is the Ed25519 SPKI DER, base64: the enroll request's public_key.
// fingerprint goes in host.json so a key from a half-finished --force is caught on load.
export function newHostKey() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  return {
    publicKey: publicKey
      .export({ type: "spki", format: "der" })
      .toString("base64"),
    privatePem: privateKey.export({ type: "pkcs8", format: "pem" }),
    fingerprint: fingerprintOf(publicKey),
  };
}

// The key of an enroll the relay answered 503 (a durable relay that committed the host but could not
// confirm it off-box), or null. The retry presents it so the relay replays the host instead of
// refusing the spent token. Kept apart from host_key.pem so an enrolled identity is never overwritten.
const PENDING_KEY = "host_key.pending.pem";
export const writePendingHostKey = (stateRoot, privatePem) =>
  writePrivate(stateRoot, PENDING_KEY, privatePem);
export const clearPendingHostKey = (stateRoot) =>
  fs.rmSync(fileIn(stateRoot, PENDING_KEY), { force: true });
export function pendingHostKey(stateRoot) {
  const file = fileIn(stateRoot, PENDING_KEY);
  if (!fs.existsSync(file)) return null;
  const privatePem = fs.readFileSync(file, "utf8");
  const publicKey = createPublicKey(createPrivateKey(privatePem));
  return {
    publicKey: publicKey
      .export({ type: "spki", format: "der" })
      .toString("base64"),
    privatePem,
    fingerprint: fingerprintOf(publicKey),
  };
}

export const writeHostKey = (stateRoot, privatePem) =>
  writePrivate(stateRoot, "host_key.pem", privatePem);

export function loadPrivateKey(stateRoot) {
  const file = fileIn(stateRoot, "host_key.pem");
  if (fs.statSync(file).mode & 0o077)
    throw new Error(`${file} is readable beyond its owner; chmod 600 it`);
  const key = createPrivateKey(fs.readFileSync(file, "utf8"));
  const expected = readHost(stateRoot)?.key_fingerprint;
  if (expected && expected !== fingerprintOf(createPublicKey(key)))
    throw new Error(
      `${file} does not match host.json (an interrupted enroll?); re-run "relay enroll --force"`,
    );
  return key;
}

// Base64 Ed25519 signature over "tldr-relay-hello\n<host_id>\n<nonce>".
export function signHello(stateRoot, hostId, nonce) {
  const message = Buffer.from(`tldr-relay-hello\n${hostId}\n${nonce}`);
  return sign(null, message, loadPrivateKey(stateRoot)).toString("base64");
}

// <base>/v0/ws with the ws/wss scheme; relay_url is stored as the https/http base.
export const relayWsUrl = (relayUrl) =>
  `${relayUrl.replace(/^http/, "ws")}/v0/ws`;
