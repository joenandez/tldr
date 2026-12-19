// Held receipts: the relay tells a sender that its message is held at a
// refused host. One deterministic receipt per message (dedupes on re-refusal).
import { receiptId } from "../../messaging/src/protocol/relay_wire.mjs";

export function createHeld({ store, nudge }) {
  function mint({ toHost, fromHost, gid, reason, status = "held" }) {
    const env = {
      v: 1,
      id: receiptId(toHost, gid),
      from: { host: toHost },
      to: { host: fromHost },
      receipt: { of: gid, status, code: reason },
    };
    const r = store.push({
      toHost: fromHost,
      fromHost: toHost,
      globalId: env.id,
      wake: false,
      env,
    });
    if (r.inserted) nudge(fromHost);
    return r;
  }
  return {
    mint,
    holdAll(hostId, reason) {
      for (const m of store.unackedMessages(hostId))
        mint({
          toHost: hostId,
          fromHost: m.from_host,
          gid: m.global_id,
          reason,
        });
    },
  };
}
