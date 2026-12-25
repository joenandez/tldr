// Body encryption at rest. Key file: exactly 32 raw bytes, mode 0600 (no group/other access).
// Stored form: "v1:" + base64(iv(12) | tag(16) | ciphertext), AES-256-GCM, AAD = global_id (not the host: a
// later agent mailbox may re-route a row to a new home host).
import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { readFileSync, statSync } from "node:fs";

const PREFIX = "v1:";
const bad = (msg) => Object.assign(new Error(msg), { exitCode: 2 });

// A regular file nobody but the owner can read; `flag` names it in the error.
export function secretFile(path, flag) {
  let st;
  try {
    st = statSync(path);
  } catch {
    throw bad(`${flag}: cannot read ${path}`);
  }
  if (!st.isFile()) throw bad(`${flag}: ${path} is not a file`);
  if (st.mode & 0o077)
    throw bad(`${flag}: ${path} is readable by group or other (chmod 600)`);
}

// Never echoes key bytes.
export function loadKey(path) {
  secretFile(path, "--key-file");
  const key = readFileSync(path);
  if (key.length !== 32)
    throw bad(`--key-file: ${path} must be exactly 32 raw bytes`);
  return key;
}

export const aadOf = (globalId) => String(globalId);

export function seal(key, aad, plaintext) {
  if (!key) return plaintext;
  const iv = randomBytes(12);
  const c = createCipheriv("aes-256-gcm", key, iv);
  c.setAAD(Buffer.from(aad));
  const body = Buffer.concat([c.update(plaintext, "utf8"), c.final()]);
  return PREFIX + Buffer.concat([iv, c.getAuthTag(), body]).toString("base64");
}

// Rows without the prefix are legacy plaintext and pass through.
export function unseal(key, aad, stored) {
  if (!stored.startsWith(PREFIX)) return stored;
  if (!key)
    throw new Error(`mailbox body is encrypted but no --key-file is set`);
  const raw = Buffer.from(stored.slice(PREFIX.length), "base64");
  const d = createDecipheriv("aes-256-gcm", key, raw.subarray(0, 12));
  d.setAAD(Buffer.from(aad));
  d.setAuthTag(raw.subarray(12, 28));
  return Buffer.concat([d.update(raw.subarray(28)), d.final()]).toString(
    "utf8",
  );
}
