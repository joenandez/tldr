// tldr-7 `recovery limit-observed`: the durable facts the CLI needs to say whether the notes `recovery limit-ended`
// wrote resumed their sessions. Read-only and DB only: no transaction write, no ps, no spawn, and no file IO (the
// daemon loop answers every poll in a few ms). The CLI reads each transcript itself (cli/limit_observe_classify.mjs
// holds the rules) and classifies with these facts, so nothing here predicts a wake path:
//
//   note_read / note_read_at  a delivery of the note was read (a launch or push marks it read before the model
//                             runs, so on its own it is not "resumed")
//   note_at                   when the earliest note was written: the transcript is read from that moment on
//   request_state, owner      the resume request and the owner process facts
//   by_hand                   the command that reopens the session by hand (null when a request is in flight,
//                             or the session id could not be passed to a shell as one word)
//
// The wait the CLI gives the resumer is its own spawn window plus a named margin (a cold spawn holds its claim
// for SPAWN_LEASE_MS).

import os from "node:os";

import { TightbeamError } from "../../protocol/envelope.mjs";
import { RECOVER_KEY_PREFIX } from "../limit_note.mjs";
import { SPAWN_LEASE_MS } from "../resumer.mjs";
import {
  IN_FLIGHT_SQL,
  REPLACED_SQL,
  REPLACEMENT_SQL,
  configEnv,
  ownerOf,
  resumeCommand,
} from "./recovery_limit_resume_command.mjs";

export const OBSERVE_MARGIN_MS = 15_000;
export const observeWaitMs = () => SPAWN_LEASE_MS + OBSERVE_MARGIN_MS;
const MAX_ENDPOINTS = 500;
const MAX_NOTES = 100;

const bad = (message, field) =>
  new TightbeamError("malformed_request", `invalid_payload: ${message}`, {
    field,
  });
const strings = (v, max) =>
  Array.isArray(v) &&
  v.length > 0 &&
  v.length <= max &&
  v.every((s) => typeof s === "string" && s.length > 0 && s.length <= 256);

const isObject = (v) => v !== null && typeof v === "object";

function parsePayload(payload) {
  const list = payload?.endpoints;
  const shapeOk = [
    isObject(payload),
    Object.keys(payload ?? {}).length === 1,
    Array.isArray(list),
    (list?.length ?? 0) <= MAX_ENDPOINTS,
  ].every(Boolean);
  if (!shapeOk)
    throw bad(
      `only endpoints (at most ${MAX_ENDPOINTS}) is accepted`,
      "payload",
    );
  list.forEach((item, i) => {
    const keys = item && typeof item === "object" ? Object.keys(item) : [];
    if (
      keys.length !== 2 ||
      !strings([item.endpoint_id], 1) ||
      !strings(item.message_ids, MAX_NOTES)
    )
      throw bad(
        `endpoints[${i}] needs endpoint_id and message_ids`,
        "endpoints",
      );
  });
  return list;
}

const requestState = (db, endpointId) =>
  db
    .prepare(
      `SELECT state FROM resume_requests WHERE endpoint_id = ?
        ORDER BY CASE WHEN state IN ('pending', 'claimed') THEN 0 ELSE 1 END, created_at DESC LIMIT 1`,
    )
    .get(endpointId)?.state ?? "none";

// The session (else the endpoint) that replaced a replaced endpoint, when one is known.
const replacementOf = (db, id) =>
  id
    ? (db
        .prepare("SELECT provider_session_id AS s FROM endpoints WHERE id = ?")
        .get(id)?.s ?? id)
    : null;

function observeOne(db, item, roots) {
  const row = db
    .prepare(
      `SELECT e.id, e.runtime, e.provider_session_id, e.authority_reference, e.state, e.owner_launch_token,
              e.owner_process_pid, e.owner_process_exited_at, e.owner_process_start_identity,
              ${REPLACED_SQL} AS replaced, ${IN_FLIGHT_SQL} AS in_flight, ${REPLACEMENT_SQL} AS replacement_id
         FROM endpoints e WHERE e.id = ?`,
    )
    .get(item.endpoint_id);
  const endpoint = row && { ...row, config_env: configEnv(row.runtime, roots) };
  if (!endpoint)
    return { endpoint_id: item.endpoint_id, reason: "endpoint_missing" };
  const notes = db
    .prepare(
      `SELECT m.created_at, d.read_at FROM messages m JOIN deliveries d ON d.message_id = m.id AND d.endpoint_id = ?
        WHERE m.id IN (SELECT value FROM json_each(?)) AND substr(m.idempotency_key, 1, ?) = ?`,
    )
    .all(
      endpoint.id,
      JSON.stringify(item.message_ids),
      RECOVER_KEY_PREFIX.length,
      RECOVER_KEY_PREFIX,
    );
  const owner = ownerOf(endpoint);
  const requestIs = requestState(db, endpoint.id);
  return {
    endpoint_id: endpoint.id,
    runtime: endpoint.runtime,
    session_id: endpoint.provider_session_id,
    cwd: endpoint.authority_reference,
    state: endpoint.state,
    facts: {
      notes: notes.length,
      note_at: notes.map((n) => n.created_at).sort()[0] ?? null,
      note_read_at:
        notes
          .map((n) => n.read_at)
          .filter(Boolean)
          .sort()[0] ?? null,
      note_read: notes.some((n) => n.read_at),
      request_state: requestIs,
      owner,
      // null for a replaced endpoint and one with a launch in flight (the shared rule in resumeCommand)
      by_hand: resumeCommand(endpoint, owner),
      replaced: Boolean(endpoint.replaced),
      replaced_by: endpoint.replaced
        ? replacementOf(db, endpoint.replacement_id)
        : null,
    },
  };
}

export const recoveryLimitObservedOp = {
  name: "recovery.limit_observed",
  allowedScopes: ["admin"],
  permission: null,
  handler(context, payload) {
    const list = parsePayload(payload);
    const started = performance.now();
    const roots = context.limitTranscript ?? {
      env: process.env,
      home: os.homedir(),
    };
    const entries = list.map((item) => observeOne(context.db, item, roots));
    context.logger?.debug?.({
      event: "recovery.limit_observed",
      params: { endpoints: list.length },
      result: { entries: entries.length },
      status: "ok",
      latency: Math.round(performance.now() - started),
    });
    return { result: { entries } };
  },
};
