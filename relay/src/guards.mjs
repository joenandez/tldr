// Process-level guards for the relay entry: a rejection nobody handled is logged with its stack and the
// relay keeps serving (its state is in SQLite, each write is one transaction).
export function installGuards(log) {
  process.on("unhandledRejection", (reason) =>
    log("relay_unhandled_error", {
      error: reason?.message ?? String(reason),
      stack: reason?.stack,
    }),
  );
}
