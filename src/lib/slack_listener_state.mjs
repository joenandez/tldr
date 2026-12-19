// A listener that stayed up for a full backoff window starts the ladder over.
export function nextFailureCount(failures, upMs, maxBackoffMs) {
  return (upMs > maxBackoffMs ? 0 : failures) + 1;
}

// running is the live child's credentials identity, or null.
export function listenerState({ identity, stopping, running, waiting }) {
  if (!identity) return "idle";
  let state = waiting ? "backoff" : "started";
  if (running) state = identity === running ? "running" : "replace";
  if (stopping) state = "stopping";
  return state;
}
