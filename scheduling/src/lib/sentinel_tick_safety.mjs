function errorDetails(err) {
  return {
    code: err?.code || null,
    message: err?.message || String(err),
  };
}

const stoodDownLine = (install, ts) =>
  JSON.stringify({
    ts,
    level: "info",
    event: "sentinel_stood_down",
    params: { installer_pid: install.pid, held_ms: install.heldMs },
  });

export async function runSentinelTickSafely({
  tick,
  standDown = () => null,
  recordFailure,
  now = () => new Date().toISOString(),
  writeFallback = (line) => process.stderr.write(`${line}\n`),
} = {}) {
  try {
    // A local install is moving the scheduler: a repair now would fight it.
    const install = standDown();
    if (install) writeFallback(stoodDownLine(install, now()));
    return install
      ? { ok: true, stood_down: true }
      : { ok: true, result: await tick() };
  } catch (err) {
    const failure = {
      ts: now(),
      kind: "sentinel_tick_failed",
      error: err?.message || String(err),
      code: err?.code || null,
    };
    try {
      recordFailure(failure);
      return { ok: false, error: errorDetails(err), failure_recorded: true };
    } catch (recordErr) {
      const recordError = errorDetails(recordErr);
      try {
        writeFallback(
          JSON.stringify({
            level: "error",
            event: "sentinel_tick_failure_record_failed",
            failure,
            record_error: recordError,
            timestamp: now(),
          }),
        );
      } catch {
        // Keep the watchdog loop alive even when every local sink is unwritable.
      }
      return {
        ok: false,
        error: errorDetails(err),
        failure_recorded: false,
        record_error: recordError,
      };
    }
  }
}
