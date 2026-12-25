// Strict session-identity capture shared by every capture path (foreground, pipe,
// file, startup finalization, recovery). One line-buffered parser per attempt:
// feed it chunks as they arrive, or hand it a finished text through captureIdentity.
//
//   split lines   a record split across chunks is captured once
//   repeats       identical identity records are one identity
//   malformed     an identity record with a missing or invalid id, or an identity
//                 candidate cut off at the end of the stream, fails with a reason
//   conflicts     a later record naming another session id or runtime fails the
//                 identity, even after an earlier record was accepted
//   foreign       a record naming another job or run fails the identity
//
// Unrelated non-JSON output lines pass. The runtime is the record's own value
// (spec.runtime_path) when present, else the runtime the caller launched.

import { StringDecoder } from "node:string_decoder";
import { TRUNCATION_MARKER } from "../executor_process_utils.mjs";
import {
  evaluateWhole,
  failure,
  looksLikeIdentity,
  readRecord,
} from "./identity_record.mjs";

export { resolveJsonPath } from "./identity_record.mjs";

// shortcut: a line longer than this without a newline is dropped as unrelated output.
const MAX_PENDING_CHARS = 1024 * 1024;

class IdentityCapture {
  constructor(spec, { runtime = null, bind = null } = {}) {
    this.spec = spec;
    this.runtime = runtime;
    this.bind = bind;
    this.decoder = new StringDecoder("utf8");
    this.lines = spec.parse === "jsonl";
    this.pending = "";
    this.sessionId = null;
    this.explicitRuntime = null;
    this.failed = null;
  }

  fail(kind, detail) {
    this.failed ||= failure(kind, detail);
  }

  conflictWith(read) {
    if (this.sessionId !== null && this.sessionId !== read.id) {
      return "identity records name different session ids";
    }
    const other = this.explicitRuntime;
    return read.runtime && other && read.runtime !== other
      ? "identity records name different runtimes"
      : null;
  }

  acceptRecord(record) {
    const read = readRecord(record, this.spec, this.bind);
    const conflict = read?.problem ? null : read && this.conflictWith(read);
    if (read?.problem) this.fail(...read.problem);
    else if (conflict) this.fail("conflict", conflict);
    else if (read) {
      this.sessionId = read.id;
      this.explicitRuntime ||= read.runtime;
    }
  }

  takeLine(text, terminated) {
    const trimmed = text.trim();
    if (!trimmed) return;
    try {
      this.acceptRecord(JSON.parse(trimmed));
    } catch {
      if (!looksLikeIdentity(trimmed, this.spec)) return;
      this.fail(
        terminated ? "malformed" : "truncated",
        terminated
          ? "unparseable identity record"
          : "identity record cut off at the end of the stream",
      );
    }
  }

  // A complete record with no newline yet (the stream may stay quiet) counts now.
  takeUnterminated() {
    if (!this.pending.endsWith("}")) return;
    try {
      this.acceptRecord(JSON.parse(this.pending));
      this.pending = "";
    } catch {
      // an incomplete record: wait for the rest
    }
  }

  feedText(text) {
    if (this.failed) return;
    this.pending += text;
    if (!this.lines) return;
    const parts = this.pending.split("\n");
    this.pending = parts.pop();
    for (const part of parts) this.takeLine(part, true);
    this.takeUnterminated();
    if (this.pending.length > MAX_PENDING_CHARS) this.pending = "";
  }

  feed(chunk) {
    this.feedText(
      typeof chunk === "string" ? chunk : this.decoder.write(chunk),
    );
  }

  end() {
    this.feedText(this.decoder.end());
    if (this.lines && !this.failed) this.takeLine(this.pending, false);
    if (this.lines) this.pending = "";
  }

  outcome() {
    if (!this.lines) return evaluateWhole(this.spec, this.pending);
    if (this.failed) return { state: "failed", failure: this.failed };
    return this.sessionId === null
      ? { state: "none" }
      : { state: "captured", id: this.sessionId };
  }

  result() {
    const outcome = this.outcome();
    const captured = outcome.state === "captured";
    const runtime = this.lines
      ? this.explicitRuntime || this.runtime
      : this.runtime;
    return {
      state: outcome.state,
      identity: captured ? { session_id: outcome.id, runtime } : null,
      failure: outcome.failure ?? null,
    };
  }
}

/**
 * @param {object} spec  a manifest `session_id.capture` block
 * @param {{runtime?: string|null, bind?: {job_id?: string, run_id?: string}|null}} [options]
 */
export function createIdentityCapture(spec, options = {}) {
  const capture = new IdentityCapture(spec, options);
  return {
    feed: (chunk) => capture.feed(chunk),
    end: () => capture.end(),
    result: () => capture.result(),
  };
}

// A finished text (finalization, recovery). The retained-output truncation marker
// cuts a line on each side, so those two fragments are not records.
export function captureIdentity(
  spec,
  { stdout = "", stderr = "" } = {},
  options,
) {
  const text = (spec.from === "stderr" ? stderr : stdout) || "";
  const capture = createIdentityCapture(spec, options);
  const segments = text.split(TRUNCATION_MARKER);
  segments.forEach((segment, index) => {
    let kept = segment;
    if (index > 0) {
      const cut = kept.indexOf("\n");
      kept = cut < 0 ? "" : kept.slice(cut + 1);
    }
    if (index < segments.length - 1)
      kept = kept.slice(0, kept.lastIndexOf("\n") + 1);
    capture.feed(kept);
  });
  capture.end();
  return capture.result();
}
