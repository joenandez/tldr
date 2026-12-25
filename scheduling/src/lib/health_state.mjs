// health-state.json: the daemon's last projected health per key (service,
// scope:<id>). Written only when a state changes (a write per scope
// per tick overflowed macOS fseventsd).
import {
  daemonHealthStatePath,
  ensureGlobalRuntimeDirs,
  readJsonIfExists,
  writeJsonAtomic,
} from "./store.mjs";

function loadHealthStates() {
  const states = readJsonIfExists(daemonHealthStatePath(), null)?.states;
  return states && typeof states === "object" && !Array.isArray(states)
    ? states
    : {};
}

function saveHealthStates(states) {
  ensureGlobalRuntimeDirs();
  writeJsonAtomic(daemonHealthStatePath(), { version: "1.0", states });
}

// A batch holds the file in memory for one daemon phase: N scopes cost one
// read and at most one write. It records only its own changes and applies
// them to a fresh read on save, so a concurrent CLI writer keeps its keys.
export function loadHealthStateBatch() {
  return { states: { ...loadHealthStates() }, changes: new Map() };
}

function setBatchState(batch, key, value) {
  if (value === undefined) delete batch.states[key];
  else batch.states[key] = value;
  batch.changes.set(key, value);
}

// Drops keys the caller no longer tracks (pruned or unregistered scopes).
export function retainHealthStateKeys(batch, keep) {
  for (const key of Object.keys(batch.states)) {
    if (!keep(key)) setBatchState(batch, key, undefined);
  }
}

export function saveHealthStateBatch(batch) {
  if (batch.changes.size === 0) return false;
  const states = loadHealthStates();
  for (const [key, value] of batch.changes) {
    if (value === undefined) delete states[key];
    else states[key] = value;
  }
  saveHealthStates(states);
  batch.changes.clear();
  return true;
}

// Sets key to nextState (in the batch when given) and returns the previous
// state. Writes nothing when the state is unchanged.
export function recordHealthState(key, nextState, batch = null) {
  const states = batch ? batch.states : loadHealthStates();
  const previous = states[key] || null;
  if (previous === nextState) return previous;
  if (batch) {
    setBatchState(batch, key, nextState);
  } else {
    states[key] = nextState;
    saveHealthStates(states);
  }
  return previous;
}
