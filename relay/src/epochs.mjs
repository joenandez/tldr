// Epoch allocation. Every NEW epoch the relay
// allocates, in agent_homes and channel_leases, is max(old + 1, epoch_floor); a restore never bumps an
// existing row. The floor is 0 until `tldr-relay restored` writes relay_meta.epoch_floor, so a relay
// never restored allocates old + 1 as before.
import { readEpochFloor } from "./restore_floor.mjs";

export function epochsApi({ db }) {
  const epochFloor = () => readEpochFloor(db);
  const nextEpoch = (old) => Math.max((old ?? 0) + 1, epochFloor());
  return { epochFloor, nextEpoch };
}
