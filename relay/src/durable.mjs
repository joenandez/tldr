// Durable ack: an off-box sync (--durable-cmd) that answers `accepted` and enrollment wait for.
import { execHook } from "./waker_hook.mjs";

// Well under the connector's 20 s op timeout (src/lib/relay_connector_link.mjs).
export const DURABLE_TIMEOUT_MS = 10_000;

const bounded = (p, timeoutMs) =>
  new Promise((resolve, reject) => {
    const t = setTimeout(
      () =>
        reject(
          Object.assign(new Error("durable sync timed out"), {
            code: "durable_timeout",
          }),
        ),
      timeoutMs,
    );
    const done = (settle) => (v) => (clearTimeout(t), settle(v));
    p.then(done(resolve), done(reject));
  });

// Group commit: one run in flight. A caller arriving while one runs joins the NEXT run (the running
// one may have started before that caller's commit). `run` resolves when everything committed before
// it started is off-box; it rejects on failure. Each caller's TOTAL wait (the run in flight plus its own
// run) is capped at timeoutMs from its arrival: it rejects with code durable_timeout.
export function createGate(run, { timeoutMs = DURABLE_TIMEOUT_MS } = {}) {
  let running = null;
  let next = null;
  const start = () => {
    const p = run();
    running = p;
    const clear = () => {
      if (running === p) running = null;
    };
    p.then(clear, clear);
    return p;
  };
  const afterRunning = () =>
    running
      .catch(() => {})
      .then(() => {
        next = null;
        return start();
      });
  const join = () => (running ? (next ??= afterRunning()) : start());
  return () => bounded(join(), timeoutMs);
}

export const durableFromCmd = (
  cmd,
  { timeoutMs = DURABLE_TIMEOUT_MS } = {},
) => {
  const hook = execHook(cmd, { timeoutMs });
  return createGate(() => hook({ event: "durable_sync" }));
};
