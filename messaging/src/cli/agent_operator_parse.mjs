// Flags of the operator verbs (drive-liveness T5): `agent status|cancel
// --operator` runs outside a session, and both verbs take `--timeout <ms>`.
// Kept free of imports so agent_commands.mjs can use it without a cycle.

export const OPERATOR_TIMEOUT_MAX_MS = 3_600_000;

// `--name value`, `--name=value`, or a bare boolean `--name`; undefined when absent.
function take(args, name, { boolean = false } = {}) {
  const index = args.findIndex(
    (token) => token === `--${name}` || token.startsWith(`--${name}=`),
  );
  if (index === -1) return undefined;
  const [token] = args.splice(index, 1);
  const inline = token.startsWith(`--${name}=`);
  return boolean && !inline
    ? true
    : inline
      ? token.slice(name.length + 3)
      : args.splice(index, 1)[0];
}

function readOperator(args, parsed, fail) {
  const operator = take(args, "operator", { boolean: true });
  if (operator === undefined) {
    if (parsed.workIds)
      fail("repeated --work is an operator read: add --operator");
    return;
  }
  if (operator !== true) fail("--operator does not take a value");
  if (parsed.command === "status" && !parsed.workId && !parsed.workIds)
    fail("--operator reads one work: use --work <work_id>");
  if (parsed.waitDeliveryMs)
    fail("--operator cannot be combined with --wait-delivery");
  parsed.operator = true;
}

function readTimeout(args, parsed, fail) {
  const timeout = take(args, "timeout");
  if (timeout === undefined) return;
  const ms = /^\d+$/.test(timeout) ? Number(timeout) : NaN;
  if (!(ms >= 1 && ms <= OPERATOR_TIMEOUT_MAX_MS))
    fail(
      `--timeout must be a whole number of milliseconds from 1 to ${OPERATOR_TIMEOUT_MAX_MS}`,
    );
  parsed.deadlineMs = ms;
}

/** Reads --operator and --timeout off `args` onto `parsed`; `fail` throws the verb's usage error. Only a flag that was given is set. */
export function parseOperatorFlags(args, parsed, fail) {
  readOperator(args, parsed, fail);
  readTimeout(args, parsed, fail);
}

/** Reads `status`'s --work (repeatable for the operator batch read) or --message onto `parsed`. */
export function parseStatusTarget(args, parsed, { takeFlag, takeMany, usage }) {
  const works = takeMany(args, "work");
  parsed.workId = works.length > 1 ? undefined : works[0];
  parsed.messageId = takeFlag(args, "message");
  const one =
    works.length > 1
      ? !parsed.messageId && works.every(Boolean)
      : Boolean(parsed.workId) !== Boolean(parsed.messageId);
  if (!one) usage("status requires exactly one of --work or --message");
  if (works.length > 1) parsed.workIds = works;
}

/** Reads --work and --by off `args` onto `parsed`; `required` and `usage` are the agent parser's. */
export function parseSupersede(args, parsed, { required, usage }) {
  parsed.workId = required(args, "work");
  parsed.byWorkId = required(args, "by");
  if (parsed.workId === parsed.byWorkId)
    usage("--by must name different work than --work", "supersede");
}

/** Reads --work, --body and the optional --key off `args` onto `parsed` (`agent nudge`); `tools` are the agent parser's. */
export function parseNudge(
  args,
  parsed,
  { requiredNonblank, takeFlag, usage },
) {
  parsed.workId = requiredNonblank(args, "work");
  parsed.body = requiredNonblank(args, "body");
  parsed.key = takeFlag(args, "key");
  if (parsed.key !== undefined && parsed.key.trim().length === 0)
    usage("--key must be nonblank", "nudge");
}
