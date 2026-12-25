// The connector's WebSocket link to the relay (docs/cross-host.md section 5). Node's global WebSocket
// (pattern: slack_socket_listener.mjs). One operation is in flight at a time: the wire has no request
// ids, so push/pull/ack are answered in order. Every frame is validated with relay_wire.mjs.
import {
  validateFrame,
  WIRE_VERSION,
} from "../../messaging/src/protocol/relay_wire.mjs";

export const HANDSHAKE_TIMEOUT_MS = 15_000;
const OP_TIMEOUT_MS = 20_000;
// The relay pings every 10 s, but the WebSocket API hides ping/pong frames from us. So any frame counts as
// proof of life, and after 10 s of silence we probe with a harmless pull (an after_seq past any head, limit 1).
// 25 s without a single frame: the relay is hung or the path is dead, close and reconnect (A12).
const PROBE_MS = 10_000;
const SILENCE_MS = 25_000;
const WATCH_MS = 1_000;
// Past any head: a restored relay floors mailbox seqs at wall-clock ms, far above 2 ** 31.
const PROBE_AFTER_SEQ = Number.MAX_SAFE_INTEGER;

const linkError = (code, message, sent = false) =>
  Object.assign(new Error(message ?? code), { code, sent });
const notConnected = () =>
  linkError("not_connected", "relay link is not connected", false);

const isChallenge = (f) => (f.t === "challenge" ? f : undefined);
const isWelcome = (f) => (f.t === "welcome" ? f : undefined);
const isAcked = (f) => (f.t === "acked" ? f : undefined);

// What each op accepts as its answer; undefined keeps waiting.
const pushAnswer = (env) => (f) => {
  if (f.t === "accepted" && f.id === env.id)
    return { ok: true, seq: f.seq, peer: f.peer };
  return f.t === "rejected" ? { ok: false, code: f.code } : undefined;
};

// Home and lease requests are answered by one status frame, or by a bare rejected (an old relay
// answers unknown_frame; a frame it dislikes gets another code). No request id: one op at a time.
const statusAnswer = (type, matches) => (f) => {
  if (f.t === type && matches(f)) return { ok: true, ...f };
  return f.t === "rejected" ? { ok: false, code: f.code } : undefined;
};

function parse(raw) {
  try {
    return JSON.parse(String(raw));
  } catch {
    return null;
  }
}

class RelayLink {
  constructor(options) {
    Object.assign(
      this,
      {
        WebSocketImpl: globalThis.WebSocket,
        opTimeoutMs: OP_TIMEOUT_MS,
        probeMs: PROBE_MS,
        silenceMs: SILENCE_MS,
        watchMs: WATCH_MS,
        handshakeTimeoutMs: HANDSHAKE_TIMEOUT_MS,
        onNudge: () => {},
        onWelcome: () => {},
        onClose: () => {},
      },
      options,
    );
    this.ws = null;
    this.open = false;
    this.waiter = null; // { accept(frame) -> result | undefined, resolve, reject, timer, sent }
    this.chain = Promise.resolve();
    this.closedOnce = false;
    this.lastFrameAt = 0;
    this.watchdog = null;
    this.welcomed = false; // a later welcome is the relay's peer-list update, not a handshake answer
    this.errorCode = null; // the relay's own reason, when it sent an error frame before closing
  }

  get connected() {
    return this.open;
  }

  settle(kind, value) {
    const w = this.waiter;
    if (!w) return;
    this.waiter = null;
    clearTimeout(w.timer);
    w[kind](value);
  }

  finish(reason) {
    if (this.closedOnce) return;
    this.closedOnce = true;
    clearInterval(this.watchdog);
    this.open = false;
    this.settle(
      "reject",
      linkError("link_dropped", reason, this.waiter?.sent ?? false),
    );
    try {
      this.ws?.close();
    } catch {
      // already closed
    }
    this.onClose(reason, this.errorCode);
  }

  // Registers the single waiter. `accept` returns undefined to keep waiting.
  expect(accept, timeoutMs, sent) {
    const waiting = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.settle(
          "reject",
          linkError("link_timeout", "no answer from the relay", sent),
        );
        this.finish("timeout");
      }, timeoutMs);
      this.waiter = { accept, resolve, reject, timer, sent };
    });
    // A send or sign that throws after this leaves the waiter behind: finish() rejects it with nobody listening.
    waiting.catch(() => {});
    return waiting;
  }

  onFrame(raw) {
    this.lastFrameAt = Date.now();
    const frame = parse(raw);
    const verdict = frame
      ? validateFrame(frame)
      : { ok: false, code: "unparseable" };
    if (verdict.ok) {
      this.dispatch(frame);
      return;
    }
    this.log({
      event: "relay_link_bad_frame",
      status: "error",
      result: { code: verdict.code, field: verdict.field },
    });
    this.finish("invalid frame");
  }

  dispatch(frame) {
    if (frame.t === "nudge") this.onNudge(frame.head_seq);
    else if (frame.t === "welcome" && this.welcomed) this.onWelcome(frame);
    else if (frame.t === "error") {
      this.errorCode = frame.code;
      this.settle("reject", linkError(frame.code, `relay: ${frame.code}`));
    } else if (this.waiter) {
      const result = this.waiter.accept(frame);
      if (result !== undefined) this.settle("resolve", result);
    }
  }

  watch() {
    const idle = Date.now() - this.lastFrameAt;
    if (idle >= this.silenceMs) {
      this.log({
        event: "relay_link_silent",
        status: "closing",
        result: { idle_ms: idle },
      });
      this.finish("relay silent");
    } else if (idle >= this.probeMs && !this.waiter)
      this.pull(PROBE_AFTER_SEQ, 1).catch(() => {}); // a timeout or drop closes the link itself
  }

  send(frame) {
    if (!this.open) throw notConnected();
    this.ws.send(JSON.stringify(frame));
  }

  // One op at a time; `sent` is false only while the frame never left this process.
  op(frame, accept) {
    const run = async () => {
      if (!this.open) throw notConnected();
      const answer = this.expect(accept, this.opTimeoutMs, true);
      this.send(frame);
      return answer;
    };
    const next = this.chain.then(run, run);
    this.chain = next.catch(() => {});
    return next;
  }

  async handshake(challenged) {
    const challenge = await challenged;
    const welcomed = this.expect(isWelcome, this.handshakeTimeoutMs, true);
    this.send({
      t: "hello",
      v: WIRE_VERSION,
      host_id: this.hostId,
      sig: this.sign(challenge.nonce),
      // Only a signed-issuer host sends one (an old relay refuses unknown fields).
      ...(this.token ? { token: this.token } : {}),
    });
    return welcomed;
  }

  // Resolves with the welcome frame; rejects with code duplicate_host|revoked|auth_failed|token_*|key_rotated|link_*.
  async connect() {
    this.closedOnce = false;
    this.welcomed = false;
    this.errorCode = null;
    this.ws = new this.WebSocketImpl(this.url);
    // Registered before the socket opens: the challenge is the relay's first frame.
    const challenged = this.expect(isChallenge, this.handshakeTimeoutMs, false);
    challenged.catch(() => {});
    const opened = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", () => resolve((this.open = true)), {
        once: true,
      });
      this.ws.addEventListener(
        "error",
        () => reject(linkError("link_failed", "cannot reach the relay")),
        { once: true },
      );
    });
    this.ws.addEventListener("message", (m) => this.onFrame(m.data));
    this.ws.addEventListener("close", () => this.finish("closed"));
    this.ws.addEventListener("error", () => this.finish("error"));
    try {
      await opened;
      const welcome = await this.handshake(challenged);
      this.welcomed = true;
      this.lastFrameAt = Date.now();
      this.watchdog = setInterval(() => this.watch(), this.watchMs);
      this.watchdog.unref();
      return welcome;
    } catch (error) {
      this.finish(error.code ?? "handshake failed");
      throw error;
    }
  }

  push(env) {
    return this.op({ t: "push", env }, pushAnswer(env));
  }

  pull(afterSeq, limit = 50) {
    const mails = [];
    return this.op({ t: "pull", after_seq: afterSeq, limit }, (f) => {
      if (f.t === "mail") mails.push({ seq: f.seq, env: f.env });
      return f.t === "drained" ? { mails, head_seq: f.head_seq } : undefined;
    });
  }

  ack(throughSeq) {
    return this.op({ t: "ack", through_seq: throughSeq }, isAcked);
  }

  homeClaim(agents) {
    return this.op(
      { t: "home.claim", agents },
      statusAnswer("home.status", () => true),
    );
  }

  homeRelease({ id, uid, epoch }) {
    return this.op(
      { t: "home.release", id, uid, epoch },
      statusAnswer("home.status", () => true),
    );
  }

  // op: acquire | renew | release
  lease(op, key) {
    return this.op(
      { t: `lease.${op}`, channel_key: key },
      statusAnswer("lease.status", (f) => f.channel_key === key),
    );
  }

  close() {
    this.finish("closed by connector");
  }
}

export const createLink = (options) => new RelayLink(options);
