// Open child work (ac-jfv.332): requests opened with `agent request --parent-work <root>` (acad-48),
// read from the open effect's declaration (parent_work.mjs), and the close check over it. Kept apart
// from parent_work.mjs: that module imports held_request.mjs, so Stop importing it would cycle.

import { tightbeamCommandName } from "../cli/package_context.mjs";
import { TightbeamError } from "../protocol/envelope.mjs";
import { userRequestState } from "./user_request_state.mjs";

/** The open requests opened with `--parent-work <rootId>`: work the holder handed on (ac-jfv.332). */
export function openChildWork(db, rootId) {
  return db
    .prepare(
      // CROSS JOIN pins the order: open roots (partial index), then each one's open effect by obligation_id.
      // Left free, the planner starts at message_effects and walks every open effect ever written.
      `SELECT o.id FROM obligations o
         CROSS JOIN message_effects me ON me.obligation_id = o.id AND me.effect = 'open'
        WHERE o.role = 'root' AND o.status = 'open'
          AND json_extract(me.effect_payload, '$.declaration.parent_work_id') = ?`,
    )
    .all(rootId)
    .map((row) => row.id);
}

// Open delegations anywhere under the root (delegate --to; an accepted one's own delegations too).
const openDelegations = (db, rootId) =>
  db
    .prepare(
      `WITH RECURSIVE tree(id) AS (
         SELECT ? UNION SELECT o.id FROM obligations o JOIN tree t ON o.parent_id = t.id
       )
       SELECT o.id FROM obligations o JOIN tree ON tree.id = o.id
        WHERE o.role = 'delegation' AND o.status = 'open'`,
    )
    .all(rootId)
    .map((row) => row.id);

/**
 * A user request's result never closes it over work still handed on (ac-jfv.332; Joe msg_e26f9e63):
 * closing would supersede the delegate's work and send a result it has not given. A request opened
 * with --parent-work is cancelled first by its requester (this holder); a delegate --to child ends
 * with its delegate's report or decline. A silent close (the result already reached the user) passes.
 */
export function checkHandedOnClose(db, { node, silent }) {
  const state =
    silent || node.role !== "root" ? null : userRequestState(db, node.id);
  if (!state) return;
  const children = openChildWork(db, state.rootId);
  const delegations = openDelegations(db, state.rootId);
  if (children.length === 0 && delegations.length === 0) return;
  const cli = tightbeamCommandName();
  const steps = [
    ...children.map(
      (id) =>
        `cancel ${id} first: ${cli} agent cancel --work ${id} --reason "<why>"`,
    ),
    ...delegations.map(
      (id) => `wait for delegation ${id} to report back (or decline)`,
    ),
  ];
  throw new TightbeamError(
    "obligation_conflict",
    `work you handed on for this request is still open, and its report will wake you; to finish now: ${steps.join("; ")}; then complete`,
    {
      field: "obligation_effect.obligation_id",
      open_child_work_ids: children,
      open_delegation_ids: delegations,
    },
  );
}
