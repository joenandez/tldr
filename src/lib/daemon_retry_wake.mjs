// When a user-route lane should tick again after a tick that failed a delivery (P0-18
// and P0-19 at load 100+). The fallback claim runs every 30 s from the last tick's start, so a
// delivery offerable 34 s after it failed waited for the tick at 60 s. Two times matter: `retry_at`,
// when a released delivery is offered again, and `held_until`, when the lease of a claim whose
// settle missed its bound ends (a held claim keeps the newer deliveries of its thread waiting).
// A claim the busy daemon did not answer (`timed_out`) is asked again at once: a notice lane gives up
// after 10 s, and the fallback would leave a waiting delivery up to 20 s more.
// Returns, for each of them, ms from now to just after it.
const MARGIN_MS = 500;

export function retryWakeInMs(results, now = Date.now()) {
  const times = (results ?? [])
    .flatMap((result) => [
      Number(result?.retry_at),
      Date.parse(result?.held_until),
    ])
    .filter((time) => time > now);
  if (results?.some((result) => result?.timed_out)) times.push(now);
  return times.map((time) => time - now + MARGIN_MS);
}
