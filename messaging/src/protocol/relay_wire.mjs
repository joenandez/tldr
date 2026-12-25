// Cross-host wire contract (connector <-> relay), see docs/cross-host.md.
// Pure module: no I/O, no imports from src/lib (messaging/ never imports
// src/lib). The relay and the connector both validate with this file.
// Table-driven on purpose: the quality gate caps total file complexity.

import { createHash } from "node:crypto";

export const WIRE_VERSION = 1;
export const MAX_FRAME_BYTES = 1024 * 1024;
export const MAX_BODY_BYTES = 256 * 1024;
export const PULL_MAX_LIMIT = 50;
export const PING_INTERVAL_MS = 10_000;
export const PONG_TIMEOUT_MS = 20_000;
// How long the relay lets the waker hook run before it SIGKILLs it. A Boat resume takes
// about 26 s to return and the host connected 28.6 s after the wake (2026-12-12); a hook that is
// killed or gives up before then reports a failure for a wake that worked. This sits a full resume
// tail above that, and above the hook's own abort with 15 s to spare: the hook's abort (Subspace:
// 45 s) must stay under this, so the hook answers with its own result and the relay never has to kill it.
export const WAKER_TIMEOUT_MS = 60_000;
export const CLOSE_OUTCOMES = Object.freeze(["success", "failure", "blocked"]);
export const RECEIPT_STATUSES = Object.freeze(["rejected", "held"]);
export const ERROR_CODES = Object.freeze([
  "auth_failed",
  "revoked",
  "duplicate_host",
  // Sent only to hosts enrolled by a signed token, which only a new connector can have.
  "token_invalid",
  "token_revoked",
  "key_rotated",
]);

const AGENT_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const AGENT_UID_RE = /^[A-Za-z0-9_-]{16,128}$/;
const CHANNEL_KEY_RE = /^(?:slack|email):\S{1,200}$/;
const HOST_RE = /^hst_[0-9a-f]{32}$/;
const GLOBAL_ID_RE = /^(hst_[0-9a-f]{32})\/((?:msg|cnv|rcp)_[0-9a-f]{24,32})$/;
const CODE_RE = /^[a-z][a-z0-9_]{0,63}$/;
const LABEL_RE = /^(?!hst_)[a-z0-9][a-z0-9-]{0,62}$/;
const NONCE_RE = /^[0-9a-f]{32,128}$/;
const SIG_RE = /^[A-Za-z0-9+/]{86}==$/; // base64 of a 64-byte Ed25519 signature
const ADDRESS_RE =
  /^(?:session:[^\s@]{1,512}|agent:[a-z][a-z0-9_-]{0,31}:[^\0]{1,4096})$/;

const isObj = (v) => Object.prototype.toString.call(v) === "[object Object]";
const isStr = (v) => typeof v === "string";
const isBool = (v) => typeof v === "boolean";
const re = (rx) => (v) => isStr(v) && rx.test(v);
const eq = (x) => (v) => v === x;
const oneOf = (list) => (v) => list.includes(v);
const int =
  (min, max = Number.MAX_SAFE_INTEGER) =>
  (v) =>
    Number.isSafeInteger(v) && v >= min && v <= max;

const fail = (code, field) => ({ ok: false, code, field });
const OK = Object.freeze({ ok: true });

export const isHostId = re(HOST_RE);
export const isWireAddress = re(ADDRESS_RE);
export const isPeerLabel = re(LABEL_RE);
export const isAgentId = re(AGENT_ID_RE);
export const isAgentUid = re(AGENT_UID_RE);
export const isChannelKey = re(CHANNEL_KEY_RE);
const codeStr = re(CODE_RE);

export function parseGlobalId(value) {
  const m = isStr(value) ? GLOBAL_ID_RE.exec(value) : null;
  return m ? { host: m[1], local: m[2] } : null;
}

export function globalId(hostId, localId) {
  const id = `${hostId}/${localId}`;
  if (!parseGlobalId(id))
    throw new TypeError(`invalid global id parts: ${hostId}, ${localId}`);
  return id;
}

// Deterministic, so a retried rejection yields the same receipt id (M1.3).
export function receiptId(ownHostId, gid) {
  if (!isHostId(ownHostId) || !parseGlobalId(gid))
    throw new TypeError("invalid receipt id input");
  return `${ownHostId}/rcp_${createHash("sha256").update(gid).digest("hex").slice(0, 24)}`;
}

const gidOf = (kind) => (v) =>
  parseGlobalId(v)?.local.startsWith(kind) === true;

// spec: field -> [predicate, required, code on failure (default bad_field)].
function shape(obj, spec, prefix = "") {
  const unknown = Object.keys(obj).find((k) => !Object.hasOwn(spec, k));
  if (unknown !== undefined) return fail("unknown_field", prefix + unknown);
  const bad = Object.entries(spec).find(([k, [pred, required]]) =>
    k in obj ? !pred(obj[k]) : required,
  );
  if (!bad) return OK;
  const [key, [, , code = "bad_field"]] = bad;
  return fail(key in obj ? code : "missing_field", prefix + key);
}

// Lazy checks, first failure wins.
const firstFail = (checks) =>
  checks.reduce((r, check) => (r.ok ? check() : r), OK);

// rules: [ok(obj), code, field]
function cross(obj, rules) {
  const bad = rules.find(([ok]) => !ok(obj));
  return bad ? fail(bad[1], bad[2]) : OK;
}

const obj = (spec) => (v) => isObj(v) && shape(v, spec).ok;
const req = (pred, code) => [pred, true, code];
const opt = (pred) => [pred, false];

const FROM = {
  host: req(isHostId),
  address: req(re(ADDRESS_RE)),
  display: opt(isStr),
};
const TO = { host: req(isHostId), address: req(re(ADDRESS_RE)) };

const EFFECT_SPECS = {
  open: {
    type: req(eq("open")),
    completion_mode: req(eq("message_committed")),
  },
  update: { type: req(eq("update")) },
  "close.fulfilled": {
    type: req(eq("close.fulfilled")),
    outcome: req(oneOf(CLOSE_OUTCOMES)),
  },
  "close.cancelled": {
    type: req(eq("close.cancelled")),
    reason: req((v) => isStr(v) && v !== ""),
    source: opt(isStr),
  },
  none: { type: req(eq("none")) },
};
export const EFFECT_TYPES = Object.freeze(Object.keys(EFFECT_SPECS));

const ENV_SPEC = {
  v: req(eq(WIRE_VERSION), "bad_version"),
  id: req(gidOf("msg_"), "bad_id"),
  thread: req(gidOf("cnv_"), "bad_id"),
  from: req(obj(FROM)),
  to: req(obj(TO)),
  effect: req(isObj),
  in_reply_to: req((v) => v === null || gidOf("msg_")(v), "bad_id"),
  subject: opt(isStr),
  reason: opt(isStr),
  body: req(isStr),
  metadata: opt(isObj),
  sent_at: req((v) => isStr(v) && !Number.isNaN(Date.parse(v))),
  root: req(isBool),
};

// B2: a close, or a reply update, is only forwarded as the root's effect.
const ROOT_ONLY = ["close.fulfilled", "close.cancelled", "update+reply"];
const rootKind = (e) => e.effect.type + (e.in_reply_to ? "+reply" : "");

const ENV_RULES = [
  [
    (e) => Buffer.byteLength(e.body, "utf8") <= MAX_BODY_BYTES,
    "body_too_large",
    "body",
  ],
  [
    (e) => e.root === true || !ROOT_ONLY.includes(rootKind(e)),
    "bad_field",
    "root",
  ],
];

function checkEffect(effect) {
  if (!Object.hasOwn(EFFECT_SPECS, effect.type))
    return fail("unknown_effect", "effect.type");
  return shape(effect, EFFECT_SPECS[effect.type], "effect.");
}

export function validateEnv(env) {
  if (!isObj(env)) return fail("not_object", "env");
  return firstFail([
    () => shape(env, ENV_SPEC),
    () => checkEffect(env.effect),
    () => cross(env, ENV_RULES),
  ]);
}

const RECEIPT_SPEC = {
  v: req(eq(WIRE_VERSION), "bad_version"),
  id: req(gidOf("rcp_"), "bad_id"),
  from: req(obj({ host: req(isHostId) })),
  to: req(obj({ host: req(isHostId) })),
  receipt: req(isObj),
};
const RECEIPT_BODY = {
  of: req(gidOf("msg_"), "bad_id"),
  status: req(oneOf(RECEIPT_STATUSES)),
  code: req(codeStr),
};
const RECEIPT_RULES = [
  // The receipt goes back to the sender of the original message.
  [
    (r) => parseGlobalId(r.receipt.of).host === r.to.host,
    "bad_id",
    "receipt.of",
  ],
  [(r) => r.id === receiptId(r.from.host, r.receipt.of), "bad_id", "id"],
];

export function validateReceipt(r) {
  if (!isObj(r)) return fail("not_object", "receipt");
  return firstFail([
    () => shape(r, RECEIPT_SPEC),
    () => shape(r.receipt, RECEIPT_BODY, "receipt."),
    () => cross(r, RECEIPT_RULES),
  ]);
}

const frameT = (name) => ({ t: req(eq(name)) });
const PEER = { host_id: req(isHostId), label: req(re(LABEL_RE)) };
const ACCEPTED_PEER = {
  online: req(isBool),
  held: req((v) => v === null || codeStr(v)),
};

// Additive, no WIRE_VERSION bump: connector-initiated requests, each answered by one status frame.
export const MAX_CLAIM_AGENTS = 200;
const HOME_ID = { id: req(re(AGENT_ID_RE)), uid: req(re(AGENT_UID_RE)) };
const HOME_STATUS = {
  ...HOME_ID,
  mine: req(isBool),
  epoch: req(int(0)),
};
const LEASE_KEY = { channel_key: req(re(CHANNEL_KEY_RE)) };

const FRAMES = {
  challenge: { ...frameT("challenge"), nonce: req(re(NONCE_RE)) },
  hello: {
    ...frameT("hello"),
    v: req(eq(WIRE_VERSION)),
    host_id: req(isHostId),
    sig: req(re(SIG_RE)),
    token: opt((v) => isStr(v) && v.length <= 4096), // Signed-issuer hosts only
  },
  welcome: {
    ...frameT("welcome"),
    host_id: req(isHostId),
    label: req(re(LABEL_RE)),
    peers: req((v) => Array.isArray(v) && v.every(obj(PEER))),
    acked_seq: req(int(0)),
    head_seq: req(int(0)),
    conflict: opt(isBool),
  },
  error: { ...frameT("error"), code: req(oneOf(ERROR_CODES)) },
  push: { ...frameT("push"), env: req(isObj) },
  accepted: {
    ...frameT("accepted"),
    id: req((v) => parseGlobalId(v) !== null, "bad_id"),
    seq: req(int(1)),
    peer: req(obj(ACCEPTED_PEER)),
  },
  rejected: {
    ...frameT("rejected"),
    id: req((v) => isStr(v) && v.length <= 200),
    code: req(codeStr),
  },
  pull: {
    ...frameT("pull"),
    after_seq: req(int(0)),
    limit: req(int(1, PULL_MAX_LIMIT)),
  },
  mail: { ...frameT("mail"), seq: req(int(1)), env: req(isObj) },
  drained: { ...frameT("drained"), head_seq: req(int(0)) },
  ack: { ...frameT("ack"), through_seq: req(int(0)) },
  acked: { ...frameT("acked"), through_seq: req(int(0)) },
  nudge: { ...frameT("nudge"), head_seq: req(int(0)) },
  "home.claim": {
    ...frameT("home.claim"),
    agents: req(
      (v) =>
        Array.isArray(v) &&
        v.length >= 1 &&
        v.length <= MAX_CLAIM_AGENTS &&
        v.every(obj(HOME_ID)),
    ),
  },
  // The epoch the releasing host holds: a stale release (older epoch) frees nothing.
  "home.release": {
    ...frameT("home.release"),
    ...HOME_ID,
    epoch: req(int(0)),
  },
  "home.status": {
    ...frameT("home.status"),
    homes: req((v) => Array.isArray(v) && v.every(obj(HOME_STATUS))),
  },
  "lease.acquire": { ...frameT("lease.acquire"), ...LEASE_KEY },
  "lease.renew": { ...frameT("lease.renew"), ...LEASE_KEY },
  "lease.release": { ...frameT("lease.release"), ...LEASE_KEY },
  "lease.status": {
    ...frameT("lease.status"),
    ...LEASE_KEY,
    held: req(isBool),
    epoch: req(int(0)),
    ttl_ms: req(int(0)),
  },
};
export const FRAME_TYPES = Object.freeze(Object.keys(FRAMES));

const CARRIES_ENV = new Set(["push", "mail"]);

function checkCarried(frame) {
  if (!CARRIES_ENV.has(frame.t)) return OK;
  const r =
    frame.env.receipt === undefined
      ? validateEnv(frame.env)
      : validateReceipt(frame.env);
  return r.ok ? r : { ...r, field: `env.${r.field}` };
}

export function validateFrame(frame) {
  if (!isObj(frame)) return fail("not_object", "frame");
  if (!Object.hasOwn(FRAMES, frame.t)) return fail("unknown_frame", "t");
  const tooBig = () =>
    Buffer.byteLength(JSON.stringify(frame), "utf8") > MAX_FRAME_BYTES
      ? fail("frame_too_large", "frame")
      : OK;
  return firstFail([
    tooBig,
    () => shape(frame, FRAMES[frame.t]),
    () => checkCarried(frame),
  ]);
}

// §6 + §15: the relay computes this from the payload, never from a client flag.
const WAKE_RULES = {
  open: () => true,
  "close.fulfilled": () => true,
  "close.cancelled": () => true,
  update: (x) => isStr(x.in_reply_to) && x.in_reply_to !== "",
  none: (x) => x.metadata?.reply_expected === true,
};

export function wakeNeeded(x) {
  const type = isObj(x) && x.receipt === undefined ? x.effect?.type : undefined;
  return Object.hasOwn(WAKE_RULES, type) && WAKE_RULES[type](x);
}

// M3: the id prefix and from.host must both be the authenticated host.
export function idPrefixMatches(x, authenticatedHostId) {
  const claimed = [parseGlobalId(x?.id)?.host, x?.from?.host];
  return (
    isHostId(authenticatedHostId) &&
    claimed.every((h) => h === authenticatedHostId)
  );
}

const MALFORMED = Object.freeze({
  result: "retry_after",
  seconds: null,
  malformed: true,
});

const WAKER_RESULTS = {
  ok: () => ({ result: "ok" }),
  retry_after: (r) =>
    int(1, 86_400)(r.seconds) && { result: "retry_after", seconds: r.seconds },
  refused: (r) => codeStr(r.reason) && { result: "refused", reason: r.reason },
};

// Hook stdout is exactly one non-empty line of JSON.
function parseLine(text) {
  const lines = isStr(text)
    ? text.split("\n").filter((l) => l.trim() !== "")
    : [];
  try {
    return JSON.parse(lines.length === 1 ? lines[0] : "null");
  } catch {
    return null;
  }
}

export function parseWakerResult(stdoutText) {
  const r = parseLine(stdoutText);
  const parsed =
    Object.hasOwn(WAKER_RESULTS, r?.result) && WAKER_RESULTS[r.result](r);
  return parsed || { ...MALFORMED };
}
