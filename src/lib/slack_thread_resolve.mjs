import { parseArgs } from "node:util";

import { lookupThreadRoot } from "./slack_channel_map.mjs";
import { tldrAgentHomeFor } from "./store.mjs";

// tldr-13: one markdown body goes to every channel, and its thread links are Slack
// permalinks. A client that is not Slack (Subspace) asks which Tightbeam conversation
// each Slack thread carries, so it can link to its own view of that conversation.
// Read-only; an unknown or unparsable link answers null, so the client keeps the Slack link.

// https://<team>.slack.com/archives/<channel>/p<10 digits><6 digits>[?thread_ts=...]
const PERMALINK =
  /^https:\/\/(?:[a-z0-9-]+\.)*slack\.com\/archives\/([A-Z0-9]+)\/p(\d{10})(\d{6})(?:[?#]|$)/u;
const TS = /^\d{10}\.\d{6}$/u;

/** {channelId, rootTs} for a Slack message permalink (thread root, from thread_ts on a reply), else null. */
export function parseSlackPermalink(url) {
  const match = PERMALINK.exec(String(url));
  const threadTs = match && new URL(match.input).searchParams.get("thread_ts");
  return (
    match && {
      channelId: match[1],
      rootTs: TS.test(threadTs ?? "") ? threadTs : `${match[2]}.${match[3]}`,
    }
  );
}

/** [{url, conversation_id}] in input order; conversation_id is null when tldr knows no thread. */
export function resolveSlackThreads({ home, urls }) {
  return urls.map((url) => {
    const thread = parseSlackPermalink(url);
    const root = thread && lookupThreadRoot(home, thread);
    return { url, conversation_id: root?.conversationId ?? null };
  });
}

// `tldr-agents slack threads --url <permalink>...`: the entry's log, failure and usage come in.
export function runThreadsEntry(rest, { log, failure, usage, home }) {
  let urls = [];
  try {
    urls =
      parseArgs({
        args: rest,
        options: {
          url: { type: "string", multiple: true },
          json: { type: "boolean" },
        },
      }).values.url ?? [];
  } catch {
    urls = [];
  }
  const links = resolveSlackThreads({ home: home ?? tldrAgentHomeFor(), urls });
  const usageFailed = urls.length === 0;
  log("slack_threads_resolved", usageFailed ? "usage" : "ok", {
    urls: links.length,
    resolved: links.filter((link) => link.conversation_id).length,
  });
  return {
    envelope: usageFailed
      ? failure("SLACK_CHANNELS_USAGE", usage)
      : { ok: true, data: { links }, error: null },
    exitCode: usageFailed ? 2 : 0,
    lines: links.map((l) => `${l.url} · ${l.conversation_id ?? "no thread"}`),
    notices: [],
  };
}
