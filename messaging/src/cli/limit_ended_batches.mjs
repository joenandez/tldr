// `recovery limit-ended`: the apply is asked in slices so no single op call holds the daemon for long (every
// agent's messaging runs on its loop). Each call judges a bounded run of endpoints and returns `next`, a cursor that
// carries the run's one episode; this asks again until `next` is null and merges the slices into the one result a
// single call would have returned. The first slice also carries the rewake (it runs once per run).

const COUNT_KEYS = ["rewoken", "noted", "skipped", "no_open_work"];

function merge(total, page) {
  return {
    ...total,
    noted: [...total.noted, ...page.noted],
    skipped: [...total.skipped, ...page.skipped],
    counts: Object.fromEntries(
      COUNT_KEYS.map((key) => [
        key,
        (total.counts[key] ?? 0) + (page.counts[key] ?? 0),
      ]),
    ),
    batches: total.batches + 1,
    next: page.next,
  };
}

/** The merged result of every slice. A cursor that does not move forward is a daemon bug: it ends the run, never spins. */
export async function applyInBatches(client, op, payload) {
  const first = await client.request(op, payload);
  let total = { ...first, batches: 1 };
  let after = null;
  while (total.next) {
    if (after !== null && total.next.after <= after)
      throw new Error("the daemon's cursor did not advance");
    after = total.next.after;
    // Slices are sequential on purpose: each cursor comes from the one before.
    // eslint-disable-next-line no-await-in-loop
    const page = await client.request(op, { ...payload, cursor: total.next });
    total = merge(total, page);
  }
  return total;
}
