// What a held request's wake or resume note asks of its holder (ac-9akau): deliver, slip once, or
// park silently. Never "say what you're doing": that is the message the user budget forbids.
import { tightbeamCommandName } from "../cli/package_context.mjs";

export function heldRule(rootId) {
  const cli = tightbeamCommandName();
  return (
    `Deliver the result: ${cli} agent complete --work ${rootId} --body "<result>". ` +
    `If it will be late, send one slip: ${cli} agent update --work ${rootId} --kind slip --eta <new time> --body "<why>". ` +
    `If you are waiting on something, park silently: ${cli} agent park --work ${rootId} --until <time>. Send the user nothing else.`
  );
}
