// Structured JSON log lines on stderr. Callers never pass bodies or secrets.
const WARN = /(_failed|_duplicate|_timeout|_error|_capped|_refused)$/;

export function jsonLog(stream = process.stderr, now = Date.now) {
  return (event, fields = {}) => {
    const level = WARN.test(event) ? "warn" : "info";
    stream.write(
      `${JSON.stringify({ ts: new Date(now()).toISOString(), level, event, ...fields })}\n`,
    );
  };
}

export const realClock = {
  now: () => Date.now(),
  setTimeout: (fn, ms) => setTimeout(fn, ms).unref(),
  clearTimeout: (h) => clearTimeout(h),
};
