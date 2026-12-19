// Which client failures mean "the daemon connection died" (a restart, an install), and the reconnect
// backoff. A leaf module: agent wait and agent events both import it without an import cycle.

export const BACKOFF_START_MS = 250;
export const BACKOFF_MAX_MS = 5_000;

const DISCONNECT_CODES = new Set([
  "connection_closed",
  "ECONNRESET",
  "EPIPE",
  "ECONNREFUSED",
  "ENOENT",
  "ENOTCONN",
  "ETIMEDOUT",
  "EAGAIN",
]);

export const isDisconnect = (error) =>
  DISCONNECT_CODES.has(error?.code) ||
  /not connected/.test(error?.message ?? "");

export const nextBackoff = (delay) => Math.min(delay * 2, BACKOFF_MAX_MS);
