import { requestAegisInboxKeySafe } from "./aegis_client.mjs";
import {
  INBOX_KEY_MIN_RELEASE,
  readInstalledAegisRelease,
  releaseAtLeast,
} from "./aegis_installed_release.mjs";
import { usesLocalClient } from "./agentmail_local_client.mjs";

// On a Mac Aegis holds the inbox and hides its id, but the broker answers inbox_key_safe (through the
// same pinned native bridge as the inbox reads) with the same 16 hex Linux derives from the id.
// Per state root: { key, legacy, refreshAt, failures, error, inflight }. key undefined = not
// resolved, else the last good "email:<hex>". legacy = the installed package receipt is CONFIRMED older
// than the release that added the op: no key and no gate, and the receipt is re-read before every due poll.
// Nothing else is legacy: on a current or unreadable receipt every failure is unresolved.
const REFRESH_MS = 3_600_000;
const RETRY_MS = 600_000; // cap on backoff, and how long a legacy verdict lasts without a poll
const BACKOFF_MS = 30_000; // a failing read backs off 30 s, doubling to RETRY_MS
export const INBOX_KEY_ENV = "TLDR_CHANNEL_INBOX_KEY";
const HEX_KEY = /^[0-9a-f]{16}$/u;
const cache = new Map();
const installed = new Map(); // state root -> { at, version }: the receipt version, re-read every RETRY_MS
const unreadableLogged = new Set();

const stderrLog = (entry) => process.stderr.write(`${JSON.stringify(entry)}\n`);

/** What the sync gate sees on macOS: { key }, { id: null } (confirmed old package), or { unresolved: true }. */
export function brokerInboxKey(stateRoot, at = Date.now()) {
  const known = cache.get(stateRoot);
  if (known?.key) return { key: known.key };
  return known?.legacy && at < known.refreshAt
    ? { id: null }
    : { unresolved: true };
}

/** The poll child refused a key that no longer matches the broker: forget it so the next due tick re-reads. */
export function requestBrokerKeyRefresh(stateRoot) {
  cache.set(stateRoot, { key: undefined, refreshAt: 0, failures: 0 });
}

function learned(ctx, hex) {
  const { stateRoot, at, known, log } = ctx;
  const key = `email:${hex}`;
  if (key !== known?.key)
    log({ event: "channel_lease_inbox_key", status: "info", params: { key } });
  cache.set(stateRoot, { key, refreshAt: at + REFRESH_MS, failures: 0 });
}

function legacy(ctx, version) {
  const { stateRoot, at, known, log } = ctx;
  if (!known?.legacy)
    log({
      event: "channel_lease_inbox_key_unsupported",
      status: "info",
      result: { reason: "package_too_old", version },
    });
  cache.set(stateRoot, {
    key: undefined,
    legacy: true,
    refreshAt: at + RETRY_MS,
    failures: 0,
  });
}

// Any failure keeps the last good key (none: unresolved) and backs off; it never becomes legacy.
function failed(ctx, error) {
  const { stateRoot, at, known, log } = ctx;
  const code = error?.code ?? "unknown";
  const failures = (known?.failures ?? 0) + 1;
  if (known?.error !== code)
    log({
      event: "channel_lease_inbox_unreadable",
      status: "warn",
      result: { code },
    });
  cache.set(stateRoot, {
    key: known?.key,
    refreshAt: at + Math.min(BACKOFF_MS * 2 ** (failures - 1), RETRY_MS),
    failures,
    error: code,
  });
}

// The installed receipt's release: re-read at most every RETRY_MS, and always after a legacy verdict so
// an upgrade is seen before the gate decides. Unreadable is null (strict), logged once.
async function receiptVersion(ctx, readInstalledRelease) {
  const { stateRoot, at, known, log } = ctx;
  const seen = installed.get(stateRoot);
  if (seen && !known?.legacy && at - seen.at < RETRY_MS) return seen.version;
  const version = await readInstalledRelease();
  installed.set(stateRoot, { at, version });
  if (releaseAtLeast(version, INBOX_KEY_MIN_RELEASE) === null) {
    if (!unreadableLogged.has(stateRoot))
      log({
        event: "channel_lease_installed_release_unreadable",
        status: "warn",
      });
    unreadableLogged.add(stateRoot);
  }
  return version;
}

async function resolveKey(ctx, readBrokerKey, readInstalledRelease) {
  const version = await receiptVersion(ctx, readInstalledRelease);
  if (releaseAtLeast(version, INBOX_KEY_MIN_RELEASE) === false)
    return legacy(ctx, version);
  const hex = await readBrokerKey();
  if (!HEX_KEY.test(hex ?? ""))
    throw Object.assign(new Error("no inbox key"), {
      code: "INBOX_KEY_UNAVAILABLE",
    });
  return learned(ctx, hex);
}

function start(ctx, readBrokerKey, readInstalledRelease) {
  const inflight = resolveKey(ctx, readBrokerKey, readInstalledRelease).catch(
    (error) => failed(ctx, error),
  );
  cache.set(ctx.stateRoot, { ...ctx.known, inflight });
  return inflight;
}

/**
 * Async step before the synchronous gate (macOS, placeholder inbox): learn the broker's key. One read in
 * flight per state root, only when the cached answer is due and a poll is due. With no key yet the tick
 * waits for the read; with a key it refreshes in the background. Never throws.
 */
export function refreshBrokerInboxKey({
  stateRoot,
  now,
  log = stderrLog,
  platform = process.platform,
  readBrokerKey = requestAegisInboxKeySafe,
  readInstalledRelease = readInstalledAegisRelease,
  due = () => true,
} = {}) {
  const known = cache.get(stateRoot);
  const at = (now ?? Date.now)();
  // A confirmed old package is re-read before every due poll, so an install is seen at the next poll.
  const fresh = !known?.legacy && at < (known?.refreshAt ?? 0);
  const idle = !known?.inflight && (fresh || !due());
  if (usesLocalClient({ platform }) || idle) return undefined;
  const inflight =
    known?.inflight ??
    start({ stateRoot, at, known, log }, readBrokerKey, readInstalledRelease);
  return known?.key === undefined ? inflight : undefined;
}

/** The leased key the poll child must still see at the broker, or null (not an inbound poll, none bound). */
export function boundInboxKeyFor(mode, env = process.env) {
  const inbound = mode !== "outbound" && mode !== "answer";
  return inbound && HEX_KEY.test(env[INBOX_KEY_ENV] ?? "")
    ? env[INBOX_KEY_ENV]
    : null;
}

/** In the poll child: null when the broker's current key equals the leased one, else the skip reason. */
export async function verifyBoundInboxKey(
  env = process.env,
  read = requestAegisInboxKeySafe,
) {
  const bound = env[INBOX_KEY_ENV];
  if (!HEX_KEY.test(bound ?? "")) return null;
  const current = await Promise.resolve()
    .then(read)
    .catch(() => null);
  if (current === bound) return null;
  return current ? "inbox_key_changed" : "inbox_key_unverified";
}

/** The child's refusal reason for this poll, or null; dependencies.readInboxKey is the test seam. */
export function inboxKeyRefusal(mode, env, dependencies) {
  return boundInboxKeyFor(mode, env)
    ? verifyBoundInboxKey(env, dependencies?.readInboxKey)
    : null;
}

/** The daemon's result for a child that skipped its poll, or null. A moved inbox also forgets the key. */
export function skippedByChild(data, stateRoot) {
  const reason = String(data.skipped);
  if (reason.startsWith("inbox_key_")) requestBrokerKeyRefresh(stateRoot);
  return reason === "lease_expired" || reason.startsWith("inbox_key_")
    ? { action: "skipped", reason }
    : null;
}
