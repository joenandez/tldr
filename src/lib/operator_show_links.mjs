import { Resolver } from "node:dns/promises";

import { requestAegisSetupStateSafe } from "./aegis_client.mjs";
import { readOwnerCredentials } from "./owner_credentials.mjs";
import { openProviderMap } from "./tightbeam_email_provider_map.mjs";
import {
  lookupInboundThread,
  lookupThreadRootByConversation,
} from "./slack_channel_map.mjs";
import { slackFetch } from "./slack_api.mjs";
import { readSlackCredentials } from "./slack_credentials.mjs";

// Links to the user's Slack and email thread for one Tightbeam message
// (ac-3d5.166). The maps live in this layer, so Tightbeam stays unaware of
// Slack and email. Read-only: every failure is no link plus one warn.

const PERMALINK_TIMEOUT_MS = 5000;
const MX_TIMEOUT_MS = 3000;
const BROKER_TIMEOUT_MS = 1000;
// The caller's --timeout bounds the whole show: links get what is left minus this margin, or are skipped.
const DEADLINE_MARGIN_MS = 500;
const MIN_LINK_BUDGET_MS = 250;
// Under this much remaining, the caller skips the links (links_skipped_deadline).
export const MIN_LINKS_BUDGET_MS = DEADLINE_MARGIN_MS + MIN_LINK_BUDGET_MS;
const GOOGLE_DOMAINS = new Set(["gmail.com", "googlemail.com"]);
const GOOGLE_MX = /(^|\.)(google|googlemail)\.com\.?$/iu;
// Gmail's web composer stamps every message it sends, Workspace included.
const GMAIL_WEB_ID = "%@mail.gmail.com>";

const mxCache = new Map();
const defaultResolveMx = (domain, timeoutMs = MX_TIMEOUT_MS) =>
  new Resolver({ timeout: timeoutMs, tries: 1 }).resolveMx(domain);

// Linux/WSL keeps the full address in owner.json; on macOS only the Aegis broker
// answers, and only with a masked "j***@example.com" (no local file holds it).
const defaultReadOwnerAddress = async ({ home, timeoutMs }) => {
  try {
    return readOwnerCredentials({ home }).ownerAddress;
  } catch {
    return (await requestAegisSetupStateSafe({ home, timeoutMs }))
      .destination_masked;
  }
};

export async function isGoogleHosted(
  domain,
  resolveMx = defaultResolveMx,
  timeoutMs = MX_TIMEOUT_MS,
) {
  const name = String(domain ?? "").toLowerCase();
  if (GOOGLE_DOMAINS.has(name)) return true;
  if (!name) return false;
  if (!mxCache.has(name))
    mxCache.set(
      name,
      Promise.resolve(resolveMx(name, timeoutMs)).then((records) =>
        records.some(({ exchange }) => GOOGLE_MX.test(exchange)),
      ),
    );
  try {
    return await mxCache.get(name);
  } catch (error) {
    mxCache.delete(name); // a failed lookup may succeed later
    throw error;
  }
}

async function slackLink({ home, messageId, conversationId, fetchImpl, left }) {
  const root =
    lookupThreadRootByConversation(home, conversationId) ??
    lookupInboundThread(home, messageId);
  if (!root) return { status: "none", url: null };
  const credentials = readSlackCredentials({ home });
  if (!credentials) return { status: "no_credentials", url: null, warn: true };
  // `credentials` passed in: the call records no token-health file (stays read-only).
  const reply = await slackFetch(
    "chat.getPermalink",
    { channel: root.channelId, message_ts: root.threadTs },
    { credentials, fetchImpl, timeoutMs: left(PERMALINK_TIMEOUT_MS) },
  );
  return { status: "ok", url: reply.permalink };
}

// Google-hosted, and the owner address when it is known in full (not masked).
// shortcut: the Gmail link opens the browser's default Google account (/u/0), so a
// multi-account user may land in the wrong mailbox; upgrade by always knowing the
// full owner address (then the link carries authuser=<address>).
async function ownerMailbox(db, { resolveMx, readOwnerAddress, home, left }) {
  let address = null;
  try {
    address = await readOwnerAddress({
      home,
      timeoutMs: left(BROKER_TIMEOUT_MS),
    });
  } catch {
    // no owner address here
  }
  const domain = address?.includes("@") ? address.split("@").pop() : "";
  if (domain)
    return {
      google: await isGoogleHosted(domain, resolveMx, left(MX_TIMEOUT_MS)),
      address: address.includes("*") ? null : address,
    };
  // No domain known: the fraction of inbound mail whose parent Message-ID Gmail's
  // web composer stamped (it stamps Workspace too). Needs at least half, and one.
  try {
    const { total, gmail } = db
      .prepare(
        "SELECT COUNT(*) AS total, COALESCE(SUM(provider_message_id LIKE ?), 0) AS gmail FROM provider_reply_parent_event",
      )
      .get(GMAIL_WEB_ID);
    return { google: gmail >= 1 && gmail * 2 >= total, address: null };
  } catch {
    return { google: false, address: null }; // an older map without the parent-event table
  }
}

async function emailLink({ home, conversationId, deps }) {
  let owner = null;
  const db = openProviderMap(home, { readOnly: true });
  let status = "none";
  let id = null;
  try {
    id =
      db
        ?.prepare(
          `SELECT external_id FROM provider_reply_binding
            WHERE conversation_id = ? AND external_id IS NOT NULL AND external_id <> ''
            ORDER BY rowid ASC LIMIT 1`,
        )
        .get(conversationId)?.external_id ?? null;
    if (id) {
      owner = await ownerMailbox(db, { ...deps, home });
      status = owner.google ? "ok" : "not_google";
    }
  } finally {
    db?.close();
  }
  return {
    status,
    url:
      status === "ok"
        ? `https://mail.google.com/mail/${owner.address ? `?authuser=${encodeURIComponent(owner.address)}` : ""}#search/rfc822msgid%3A${encodeURIComponent(id.replace(/^<|>$/gu, ""))}`
        : null,
  };
}

/**
 * [{channel, url}], Slack first, then email; [] when neither channel carried the thread.
 * `log` gets one info event for the call and one warn per channel that failed.
 */
export async function threadLinksFor({
  home,
  messageId,
  conversationId,
  log = () => {},
  fetchImpl = globalThis.fetch,
  resolveMx = defaultResolveMx,
  readOwnerAddress = defaultReadOwnerAddress,
  budgetMs, // the caller's remaining --timeout; undefined means unbounded
}) {
  const startedAt = Date.now();
  const deadline =
    budgetMs === undefined
      ? Infinity
      : startedAt + budgetMs - DEADLINE_MARGIN_MS;
  // Each step gets its cap, or what is left of the budget.
  const left = (cap) => Math.max(1, Math.min(cap, deadline - Date.now()));
  const attempt = async (channel, run) => {
    try {
      const outcome = await run();
      if (outcome.warn)
        log({
          level: "warn",
          event: "operator_show_link_unavailable",
          params: { channel, message_id: messageId },
          status: outcome.status,
        });
      return outcome;
    } catch (error) {
      log({
        level: "warn",
        event: "operator_show_link_unavailable",
        params: { channel, message_id: messageId },
        result: {
          code: error?.slackError ?? error?.code ?? "error",
          message: error?.message,
        },
        status: "error",
      });
      return { status: "error", url: null };
    }
  };
  const [slack, email] = await Promise.all([
    attempt("slack", () =>
      slackLink({ home, messageId, conversationId, fetchImpl, left }),
    ),
    attempt("email", () =>
      emailLink({
        home,
        conversationId,
        deps: { resolveMx, readOwnerAddress, left },
      }),
    ),
  ]);
  const links = [
    ["slack", slack],
    ["email", email],
  ]
    .filter(([, outcome]) => outcome.url)
    .map(([channel, outcome]) => ({ channel, url: outcome.url }));
  log({
    level: "info",
    event: "operator_show_links",
    params: { message_id: messageId },
    result: {
      channels: links.map(({ channel }) => channel),
      slack: slack.status,
      email: email.status,
    },
    status: "ok",
    latency_ms: Date.now() - startedAt,
  });
  return links;
}
