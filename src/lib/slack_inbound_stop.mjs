// A line whose daemon phase gave up on the drain, before it or while it was handled, stays for the
// next drain. That one may have read the line and rotated the inbox by now, so this drain must not
// touch the cursor again; the dedupe record keeps the line from being handled twice.
export const unlessGivenUp = async (signal, work) => {
  const outcome = signal?.aborted ? "retry" : await work();
  return signal?.aborted ? "retry" : outcome;
};

// A launch still starting is waiting, not failing: ok stays true.
export function stopDrain({ counts, entry, outcome, signal }) {
  if (outcome === "retry") {
    counts.ok = false;
    counts.abort_cause = abortCause(signal);
  } else counts.pending += 1;
  counts.stopped_at = `slack:${entry.channel}:${entry.ts}`;
}

// Why an aborted phase stopped the drain; the drain stops at the first line, so once per tick.
function abortCause(signal) {
  if (!signal?.aborted) return undefined;
  return signal.reason?.code === "daemon_phase_timeout"
    ? "phase_timeout"
    : "aborted";
}
