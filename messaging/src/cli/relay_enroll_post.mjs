// The enroll POST, and a signed host's same-key replay on a re-run (split from relay_enroll.mjs).
// The token goes only into the POST body: never into a log, error message, argv or env.
import { createPublicKey } from "node:crypto";

import { isHostId, isPeerLabel } from "../protocol/relay_wire.mjs";
import {
  loadPrivateKey,
  readHost,
  writeHost,
  writePeers,
} from "../protocol/relay_host.mjs";
import {
  isIssuerFlag,
  RelayEnrollError,
  readToken,
  moveTokenFile,
  tokenSubject,
} from "./relay_enroll_issuer.mjs";

const ENROLL_TIMEOUT_MS = 15_000;
// The replay on a re-run is best effort: an unresponsive relay must not hold up the grants.
const REPLAY_TIMEOUT_MS = 3_000;

const validPeers = (peers) =>
  Array.isArray(peers) &&
  peers.every((p) => isHostId(p?.host_id) && isPeerLabel(p?.label));

export async function postEnroll({
  fetchFn,
  base,
  body,
  timeoutMs = ENROLL_TIMEOUT_MS,
}) {
  let res;
  try {
    res = await fetchFn(`${base}/v0/enroll`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      // A redirect would re-send the token body to wherever it points.
      redirect: "error",
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    throw new RelayEnrollError(
      "relay_unreachable",
      `cannot reach relay ${base}: ${err.cause?.code ?? err.name}`,
    );
  }
  const json = await res.json().catch(() => null);
  if (!res.ok) {
    const code =
      typeof json?.error?.code === "string" &&
      /^[a-z][a-z0-9_]{0,63}$/.test(json.error.code)
        ? json.error.code
        : `http_${res.status}`;
    throw Object.assign(
      new RelayEnrollError(code, `relay refused enrollment: ${code}`),
      { status: res.status },
    );
  }
  const valid =
    isHostId(json?.host_id) &&
    isPeerLabel(json.label) &&
    validPeers(json.peers) &&
    isIssuerFlag(json.issuer);
  if (!valid)
    throw new RelayEnrollError(
      "bad_relay_response",
      "relay enroll response is malformed",
    );
  return json;
}

// A signed host's re-run replays its enroll with the same key. The relay answers with the same host
// (a no-op), or a new one when the issuer removed the old host and the Mac was added again.
// A token for another subject is refused (key_in_use) and changes nothing here. Unreachable
// or refused otherwise (a revoked token): only the token path moves; the connector retries.
async function postReplay({ stateRoot, existing, token, fetchFn }) {
  const publicKey = createPublicKey(loadPrivateKey(stateRoot))
    .export({ type: "spki", format: "der" })
    .toString("base64");
  const body = { token, public_key: publicKey };
  return postEnroll({
    fetchFn,
    base: existing.relay_url,
    body,
    timeoutMs: REPLAY_TIMEOUT_MS,
  });
}

function newHost(stateRoot, res) {
  writePeers(stateRoot, res.peers);
  writeHost(stateRoot, {
    ...readHost(stateRoot),
    host_id: res.host_id,
    label: res.label,
    enrolled_at: new Date().toISOString(),
  });
}

const subjectChanged = () =>
  new RelayEnrollError(
    "subject_changed",
    "this token is for another identity; use --reenroll to enroll a new host",
  );

// A host keeps its subject: a token for another one is refused here, before the network and before any write.
// A host with no recorded subject (enrolled before host.json kept it) keeps its token path until the relay
// accepts the new token, and then learns the subject. The file is read once: what is checked is what is sent.
export async function replaySigned(args) {
  const { stateRoot, existing, tokenFile, log } = args;
  const token = readToken(tokenFile);
  const subject = tokenSubject(token);
  if (existing.subject && subject !== existing.subject) throw subjectChanged();
  const res = await postReplay({ ...args, token }).catch((err) => ({ err }));
  if (res.err?.code === "key_in_use") throw subjectChanged();
  if (existing.subject || !res.err)
    moveTokenFile(stateRoot, { ...existing, subject }, tokenFile);
  const moved = !res.err && res.host_id !== existing.host_id;
  if (moved) newHost(stateRoot, res);
  log({
    event: "relay_enroll_replay",
    status: res.err ? "skipped" : moved ? "new_host" : "same_host",
    result: res.err
      ? { code: res.err.code ?? "error" }
      : { host_id: res.host_id },
  });
}
