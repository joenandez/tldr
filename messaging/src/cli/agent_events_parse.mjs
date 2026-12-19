// Flags of the conversation-event verbs (tldr-21): `agent events append|follow`, `agent interrupt --operator`,
// and `--message-key` on send/reply. Import-free so agent_commands.mjs can use it without a cycle; the
// agent parser's own helpers (`takeFlag`, `required`, `usage`) are passed in, like agent_operator_parse.mjs.

export const MESSAGE_KEY_MAX = 128;

const nonblankThread = (args, { required, usage }, verb) => {
  const thread = required(args, "thread");
  if (thread.trim().length === 0) usage("--thread must be nonblank", verb);
  return thread;
};

function readAfter(args, { takeFlag, usage }) {
  const after = takeFlag(args, "after");
  if (after === undefined) return 0;
  if (!/^\d+$/.test(after) || !Number.isSafeInteger(Number(after)))
    usage("--after must be a whole number of 0 or more", "events");
  return Number(after);
}

/** Reads `append|follow` and its flags off `args` onto `parsed` (`agent events`); `tools` are the agent parser's. */
export function parseEvents(args, parsed, tools) {
  const sub = args.shift();
  if (sub !== "append" && sub !== "follow")
    tools.usage("events needs append or follow", "events");
  parsed.sub = sub;
  if (args.length === 1 && ["--help", "-h"].includes(args[0])) {
    args.length = 0;
    parsed.help = true;
    return;
  }
  parsed.thread = nonblankThread(args, tools, "events");
  if (sub !== "follow") return;
  parsed.after = readAfter(args, tools);
  const operator = tools.takeFlag(args, "operator", { boolean: true });
  if (operator !== undefined && operator !== true)
    tools.usage("--operator does not take a value", "events");
  if (operator) parsed.operator = true;
}

/** Reads --thread off `args` onto `parsed` (`agent interrupt`). */
export function parseInterrupt(args, parsed, tools) {
  parsed.thread = nonblankThread(args, tools, "interrupt");
}

/** `--message-key <key>`, else `TLDR_MESSAGE_KEY`; undefined when neither is set. Bounds: 1 to 128 characters. */
export function readMessageKey(args, { takeFlag, usage }, env = process.env) {
  const flag = takeFlag(args, "message-key");
  const fromEnv = flag === undefined && env.TLDR_MESSAGE_KEY;
  const key = flag ?? (fromEnv || undefined);
  if (key === undefined) return undefined;
  if (key.length < 1 || key.length > MESSAGE_KEY_MAX)
    usage(
      `${flag === undefined ? "TLDR_MESSAGE_KEY" : "--message-key"} must be 1 to ${MESSAGE_KEY_MAX} characters`,
    );
  return key;
}

/**
 * The client with `metadata.message_key` merged into every message.commit it sends; `client` itself when
 * there is no key. One seam for every commit path of send and reply (follow-up, closed follow-up, work update).
 */
export function withMessageKey(client, messageKey) {
  if (!messageKey) return client;
  return new Proxy(client, {
    get(target, prop) {
      if (prop === "request")
        return (op, payload, ...rest) =>
          target.request(
            op,
            op === "message.commit"
              ? {
                  ...payload,
                  metadata: { ...payload.metadata, message_key: messageKey },
                }
              : payload,
            ...rest,
          );
      const value = Reflect.get(target, prop, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}
