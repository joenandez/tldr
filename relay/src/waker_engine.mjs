// Waker engine: per-host timers and the fire cycle (gate, hook call, apply result).
import { parseWakerResult } from "../../messaging/src/protocol/relay_wire.mjs";
import { HOLD_S, HOUR_MS, capWaitMs, retrySeconds } from "./waker_policy.mjs";

const MALFORMED = { result: "retry_after", seconds: null, malformed: true };
const iso = (ms) => new Date(ms).toISOString();

export class WakeEngine {
  constructor({
    store,
    clock,
    hook,
    log,
    isOnline,
    onRefused,
    holdMs = HOLD_S * 1000,
  }) {
    Object.assign(this, {
      store,
      clock,
      hook,
      log,
      isOnline,
      onRefused,
      holdMs,
    });
    this.timers = new Map(); // host_id -> { at, handle }
    this.firing = new Set();
  }

  disarm(id) {
    const t = this.timers.get(id);
    if (t) this.clock.clearTimeout(t.handle);
    this.timers.delete(id);
  }

  // Timers run only while the host is offline and no call is in flight.
  armable(id, h) {
    const scheduled = Boolean(h?.wake_next_at) && h.wake_state !== "idle";
    return (
      Boolean(this.hook) &&
      scheduled &&
      !this.isOnline(id) &&
      !this.firing.has(id)
    );
  }

  // Idempotent: one timer per host, keyed by its persisted wake_next_at.
  arm(id) {
    const h = this.store.getHost(id);
    if (!this.armable(id, h)) return;
    const at = Date.parse(h.wake_next_at);
    if (this.timers.get(id)?.at === at) return;
    this.disarm(id);
    const handle = this.clock.setTimeout(
      () => {
        this.timers.delete(id);
        return this.fire(id).catch((error) =>
          this.log("relay_waker_error", {
            host_id: id,
            error: error?.message,
            stack: error?.stack,
          }),
        );
      },
      Math.max(0, at - this.clock.now()),
    );
    this.timers.set(id, { at, handle });
  }

  clearState(id, why) {
    this.disarm(id);
    if (this.store.getHost(id)?.wake_state === "idle") return;
    this.store.setWake(id, {
      state: "idle",
      attempts: 0,
      next_at: null,
      reason: null,
    });
    this.log("wake_cleared", { host_id: id, why });
  }

  defer(id, waitMs) {
    this.store.setWake(id, {
      state: "in_flight",
      next_at: iso(this.clock.now() + waitMs),
    });
    this.log("wake_capped", { host_id: id, wait_ms: waitMs });
    this.arm(id);
  }

  blocked(id, h) {
    const gone = !h || Boolean(h.revoked_at);
    return gone || !this.hook || this.firing.has(id) || this.isOnline(id);
  }

  // The host and pending summary when a call is due now, else null.
  gate(id) {
    const h = this.store.getHost(id);
    if (this.blocked(id, h)) return null;
    const pending = this.store.pending(id);
    if (!pending.wake) {
      this.clearState(id, "no_wake_mail");
      return null;
    }
    const calls = this.store.wakeCallsSince(id, this.clock.now() - HOUR_MS);
    const wait = capWaitMs(calls, this.clock.now());
    if (wait > 0) this.defer(id, wait);
    return wait > 0 ? null : { h, pending };
  }

  async callHook(h, pending) {
    const started = this.clock.now();
    let out = "";
    let status = "ok";
    try {
      out = await this.hook({
        host_id: h.host_id,
        label: h.label,
        pending: pending.count,
        oldest_at: pending.oldest_at,
      });
    } catch (e) {
      status = e.code ?? "hook_error";
    }
    const result = status === "ok" ? parseWakerResult(out) : { ...MALFORMED };
    this.store.logWake(h.host_id, result.result);
    this.log("wake_result", {
      host_id: h.host_id,
      result: result.result,
      hook_status: status,
      reason: result.reason,
      seconds: result.seconds,
      latency_ms: this.clock.now() - started,
    });
    return result;
  }

  apply(id, result, attempts) {
    const { store, clock } = this;
    if (store.getHost(id).wake_state === "idle") return; // acked while the hook ran
    if (result.result === "refused") {
      store.setWake(id, {
        state: "refused",
        attempts,
        next_at: iso(clock.now() + this.holdMs),
        reason: result.reason,
      });
      this.onRefused(id, result.reason);
    } else {
      const next = clock.now() + retrySeconds(result, attempts) * 1000;
      store.setWake(id, {
        state: "in_flight",
        attempts,
        next_at: iso(next),
        reason: null,
      });
    }
  }

  async fire(id) {
    const due = this.gate(id);
    if (!due) return;
    const attempts =
      due.h.wake_state === "refused" ? 1 : due.h.wake_attempts + 1;
    this.firing.add(id);
    this.store.setWake(id, { state: "in_flight", attempts, reason: null });
    this.log("wake_fire", {
      host_id: id,
      attempt: attempts,
      pending: due.pending.count,
    });
    try {
      this.apply(id, await this.callHook(due.h, due.pending), attempts);
    } finally {
      this.firing.delete(id);
    }
    this.arm(id);
  }

  stop() {
    [...this.timers.keys()].forEach((id) => this.disarm(id));
  }
}
