// Waker events: when to start, pause, resume and clear a host's wake cycle
// (design §7, §15 M2). State is persisted in hosts.wake_*.
import { WakeEngine } from "./waker_engine.mjs";
import { GRACE_S } from "./waker_policy.mjs";

const iso = (ms) => new Date(ms).toISOString();

class Waker {
  constructor(deps) {
    const { store, clock, log, graceMs = GRACE_S * 1000 } = deps;
    Object.assign(this, { store, clock, log, graceMs });
    this.engine = new WakeEngine(deps);
  }

  trigger(id) {
    const at = iso(this.clock.now());
    this.store.setWake(id, {
      state: "in_flight",
      attempts: 0,
      next_at: at,
      reason: null,
    });
    this.log("wake_triggered", { host_id: id });
    return this.engine.fire(id);
  }

  resume(h) {
    const keep = h.wake_next_at ? Date.parse(h.wake_next_at) : 0;
    const at = Math.max(keep, this.clock.now() + this.graceMs);
    const state = h.wake_state === "refused" ? "refused" : "in_flight";
    this.store.setWake(h.host_id, {
      state,
      attempts: h.wake_attempts,
      next_at: iso(at),
    });
    this.log("wake_resumed", { host_id: h.host_id, at: iso(at) });
    this.engine.arm(h.host_id);
  }

  refusedAndDue(h) {
    return (
      h.wake_state === "refused" &&
      Date.parse(h.wake_next_at) <= this.clock.now()
    );
  }

  // New wake-class mail for an offline host.
  async onWakeMail(id) {
    const h = this.store.getHost(id);
    const eligible = Boolean(h) && !h.revoked_at;
    if (eligible && (h.wake_state === "idle" || this.refusedAndDue(h)))
      await this.trigger(id);
  }

  onConnect(id) {
    this.engine.disarm(id);
  }

  async onDisconnect(id) {
    if (!this.store.pending(id).wake) return;
    if (this.store.getHost(id)?.wake_state === "idle") await this.trigger(id);
    else this.engine.arm(id);
  }

  onAck(id) {
    if (!this.store.pending(id).wake) this.engine.clearState(id, "acked");
  }

  // Relay start: grace, then check every host that still has unacked wake mail.
  start() {
    for (const h of this.store.listHosts()) {
      if (this.store.pending(h.host_id).wake) this.resume(h);
      else this.engine.clearState(h.host_id, "restart_no_wake_mail");
    }
  }

  // Picks up CLI writes (hosts wake) made by another process.
  rescan() {
    for (const h of this.store.listHosts())
      if (h.wake_state !== "idle") this.engine.arm(h.host_id);
  }

  stop() {
    this.engine.stop();
  }
}

export const createWaker = (deps) => new Waker(deps);
