// CLI side of the per-request user message budget (ac-9akau): `ack --eta`, `ask`, typed `update`,
// `park --until`, a bodyless `complete`, and `decline` / `reply` on a user request. The daemon
// enforces the budget (user_request_state.mjs); this module parses the verbs and labels the result.
import { workNotFound } from "./agent_commands.mjs";
import { parseWakeAt } from "./agent_delegate_at.mjs";

// shortcut: a size maps to a fixed duration; tune it from measured delivery times once there is data.
const SIZE_MS = {
  XS: 30 * 60_000,
  S: 2 * 3_600_000,
  M: 6 * 3_600_000,
  L: 24 * 3_600_000,
  XL: 72 * 3_600_000,
  XXL: 168 * 3_600_000,
};
const ASK_KINDS = ["clarify", "blocker"];
const UPDATE_KINDS = [...ASK_KINDS, "milestone", "slip"];

/** `--eta`: a size (XS..XXL), a duration (2m, +1h) or an ISO-8601 time; returns ISO UTC. */
export function parseEta(value, now = Date.now()) {
  const size = SIZE_MS[value.toUpperCase()];
  if (size) return new Date(now + size).toISOString();
  try {
    return parseWakeAt(value, now);
  } catch (error) {
    // tldr-41: the wait-timeout bound read "between 1ms and 57600000ms"; say the maximum and what reaches further.
    const max = /must be between 1ms and (\d+)ms/.exec(error.message);
    if (max && !/^\+?0+[smhd]?$/i.test(value.trim()))
      throw new RangeError(
        `--eta durations are at most ${Number(max[1]) / 3_600_000}h; for later, use a size (L 24h, XL 72h, XXL 168h) or an ISO-8601 time such as 2026-10-28T15:00:00Z`,
      );
    throw error;
  }
}

function timeFlag({ args, name, verb }, { takeFlag, usage }) {
  const value = takeFlag(args, name);
  if (value === undefined) return undefined;
  try {
    return name === "eta" ? parseEta(value) : parseWakeAt(value);
  } catch (error) {
    return usage(error.message.replaceAll("--at", `--${name}`), verb);
  }
}

const optionalBody = (args, resolveBodyInput) =>
  args.some((token) => /^--body(-file)?(=|$)/.test(token))
    ? resolveBodyInput(args)
    : null;

function parsePark(args, parsed, helpers) {
  parsed.wakeAt = timeFlag({ args, name: "until", verb: "park" }, helpers);
  if (!parsed.wakeAt) helpers.usage("park requires --until <time>", "park");
  parsed.atText = parsed.wakeAt;
  const body = optionalBody(args, helpers.resolveBodyInput);
  parsed.bodyDefaulted = body === null;
  parsed.body = body ?? `Parked until ${parsed.wakeAt}`;
  Object.assign(parsed, { command: "delegate", verb: "park" });
}

function parseKind(args, parsed, { takeFlag, usage }) {
  const verb = parsed.command;
  const kind = takeFlag(args, "kind");
  const kinds = verb === "ask" ? ASK_KINDS : UPDATE_KINDS;
  if (verb === "ask" && kind === undefined)
    usage("ask requires --kind clarify or --kind blocker", verb);
  if (kind !== undefined && !kinds.includes(kind))
    usage(`--kind must be one of ${kinds.join(", ")}`, verb);
  if (kind === "slip" && !parsed.etaAt)
    usage("a slip needs the new time: add --eta <time|size>", verb);
  if (verb === "update" && kind === undefined && parsed.etaAt)
    usage(
      "an eta moves only with a slip: add --kind slip (or --kind milestone)",
      verb,
    );
  if (ASK_KINDS.includes(kind) && parsed.etaAt)
    usage("an ask waits on the user: drop --eta", verb);
  parsed.kind = kind;
}

/**
 * Parses ack, update, complete, ask and park (`parsed.command`) into `parsed`. `ask` runs as a typed
 * update and `park` as `delegate --at`; `parsed.verb` keeps the name typed. False for other verbs.
 */
export function parseWorkVerb(args, parsed, helpers) {
  const command = parsed.command;
  if (!["ack", "update", "complete", "ask", "park"].includes(command))
    return false;
  parseWorkTarget(args, parsed, helpers);
  if (command === "park") parsePark(args, parsed, helpers);
  else if (command === "complete")
    parsed.body = optionalBody(args, helpers.resolveBodyInput);
  else parseMessage(args, parsed, helpers);
  return true;
}

// ack, ask and update: a body, an optional eta and (ask, update) a kind.
function parseMessage(args, parsed, helpers) {
  const command = parsed.command;
  parsed.body = helpers.resolveBodyInput(args);
  parsed.etaAt = timeFlag({ args, name: "eta", verb: command }, helpers);
  if (command !== "ack") parseKind(args, parsed, helpers);
  if (command === "ask")
    Object.assign(parsed, { command: "update", verb: "ask" });
}

/** The typed fields an ack or update carries on its effect. */
export const budgetEffectFields = (command) => ({
  ...(command.kind ? { kind: command.kind } : {}),
  ...(command.etaAt ? { eta_at: command.etaAt } : {}),
});

// Resolve a notice's message id before doing any work or looking up a retry.
export function parseWorkTarget(args, parsed, { takeFlag, usage }) {
  const work = takeFlag(args, "work");
  const message = takeFlag(args, "message");
  if (
    (work !== undefined && message !== undefined) ||
    !(work ?? message)?.trim()
  )
    usage(`${parsed.command} requires exactly one of --work or --message`);
  parsed.workId = work ?? message;
  if (message !== undefined || work.startsWith("msg_"))
    parsed.workMessageId = parsed.workId;
}

// Like heldWork, use only the message's own lineage. The same thread
// may have another open request that this message cannot act on.
export async function messageWork(client, session, command) {
  const { workMessageId, ...rest } = command;
  const message = await client.request("message.read", {
    message_id: workMessageId,
    principal_id: session.principal_id,
    endpoint_id: session.endpoint_id,
  });
  const root = message.root_obligation_id;
  if (!root) throw workNotFound();
  return { ...rest, workId: root };
}

export const isUserWork = (chain) =>
  typeof chain?.user_origin_message_id === "string";

/** An untyped update or park on user work that reached no channel is a quiet status, by design. */
export function quietLabel(command, chain, response) {
  if (command.command === "complete" && command.body === null)
    return {
      ...response,
      user_notified: false,
      confirmation: "Completed silently · the result already reached the user",
    };
  const quiet =
    isUserWork(chain) &&
    !command.kind &&
    Array.isArray(response.channel_deliveries) &&
    response.channel_deliveries.length === 0;
  if (!quiet) return response;
  const { confirmation_warning: _warning, ...rest } = response;
  return {
    ...rest,
    user_notified: false,
    confirmation: command.wakeAt
      ? `Request parked until ${command.wakeAt} · not sent to the user`
      : "Status saved in the thread · not sent to the user (only ask, --kind milestone|slip, or complete notify)",
  };
}
