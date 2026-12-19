// ac-9glj: every way a held email claim leaves without a delivered outcome. Each hands the claim
// back (or fails it) with a cause the sender can read, and logs exactly one line, so no claim ends
// by a silent lease expiry. `exit` is { channel, claim, startedAt }.

// A cause the daemon accepts (claims_shared.mjs isConsumerCause): the broker's code when the
// transport wrapped one (PROVIDER_UNAVAILABLE), else the error's own code.
const CAUSE = /^[A-Za-z0-9_.:-]{1,64}$/u;
export function causeOf(error, fallback) {
  return (
    [error?.cause?.code, error?.code].find((code) => CAUSE.test(code ?? "")) ??
    fallback
  );
}

// Errors whose claim was already handed back, so an outer catch does not release it twice.
export const handedBack = new WeakSet();

function logClaimExit({ claim, startedAt }, { level = "warn", ...fields }) {
  process.stderr.write(
    `${JSON.stringify({
      ts: new Date().toISOString(),
      level,
      event: "tightbeam_email_claim_exit",
      params: { delivery_id: claim.delivery_id, message_id: claim.message_id },
      ...fields,
      latency_ms: Date.now() - startedAt,
    })}\n`,
  );
}

const key = ({ claim }) => ({
  delivery_id: claim.delivery_id,
  token: claim.token,
});

// Hands the claim back with its cause; Tightbeam re-offers it after its own backoff and, once the
// budget is spent, fails the copy with this cause (claim_attempts_exhausted:<cause>).
export async function releaseWithCause(exit, cause) {
  let released;
  try {
    released = await exit.channel.releaseEmailDelivery({ ...key(exit), cause });
  } catch (error) {
    released = { ok: false, code: causeOf(error, "release_threw") };
  }
  const ok = released?.ok === true;
  const releaseError = released?.code || "release_failed";
  logClaimExit(exit, {
    result: ok ? "released" : "release_failed",
    error: cause,
    ...(ok ? {} : { release_error: releaseError }),
    status: ok ? "ok" : "release_failed",
  });
  const base = { ok: false, delivery_id: exit.claim.delivery_id };
  return ok
    ? { ...base, error: cause, retryable: true, released: true }
    : { ...base, error: releaseError };
}

export async function failWithCause(exit, cause) {
  let completed;
  try {
    completed = await exit.channel.completeEmailDelivery({
      ...key(exit),
      outcome: "failed",
      cause,
    });
  } catch {
    // The claim is still held: hand it back with the same cause rather than leave it to its lease.
    return releaseWithCause(exit, cause);
  }
  logClaimExit(exit, {
    level: "error",
    result: "failed",
    error: cause,
    status: completed?.ok === true ? "ok" : "complete_failed",
  });
  return completed;
}

export async function completeDelivered(exit) {
  const completed = await exit.channel.completeEmailDelivery({
    ...key(exit),
    outcome: "delivered",
  });
  if (completed?.ok === true)
    return {
      ok: true,
      delivery_id: exit.claim.delivery_id,
      message_id: exit.claim.message_id,
    };
  // The provider holds the send; a re-claim finds its acceptance and completes without resending.
  const code = completed?.code || "complete_failed";
  await releaseWithCause(exit, code);
  return {
    ok: false,
    delivery_id: exit.claim.delivery_id,
    error: code,
    retryable: true,
  };
}

// A send that threw. Permanent: fail the copy with its cause. Ambiguous or retryable: the provider
// may hold this send, but the re-claim resends under the same idempotency key, which the provider
// deduplicates, so releasing now resends no more often than a lease expiry would, and says why.
// An ambiguous send is still rethrown, so the lane stops its drain as before.
export async function settleSendFailure(exit, error) {
  const ambiguous = error?.ambiguous === true;
  const cause = causeOf(
    error,
    ambiguous ? "provider_ambiguous" : "provider_rejected",
  );
  const code = error?.code || "provider_rejected";
  if (error?.retryable === false) {
    const failed = await failWithCause(exit, cause);
    if (failed?.released) return failed;
    return { ok: false, delivery_id: exit.claim.delivery_id, error: code };
  }
  const released = await releaseWithCause(exit, cause);
  if (ambiguous) {
    handedBack.add(error);
    throw error;
  }
  return released.released ? { ...released, error: code } : released;
}

// A reply-parent decision that settled the copy itself (skipped, deferred) or could not settle it.
export function logReplyParentExit(exit, settled) {
  const held = settled.retryable === true;
  logClaimExit(exit, {
    level: held ? "warn" : "info",
    result: held ? "settle_failed" : settled.deferred ? "deferred" : "skipped",
    error: settled.error,
    status: held ? "settle_failed" : "ok",
  });
}
