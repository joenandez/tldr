import { readLink } from "./transports/email/render/markdown_inline.mjs";

// Slack mrkdwn shows a markdown link [text](url) as raw text (ac-jfv.314). One markdown body goes
// to every channel, so the Slack boundary rewrites each link to Slack's <url|text>. Code spans and
// fenced blocks stay literal; bare URLs and links Slack cannot open (relative, #anchor) are untouched.
const SLACK_SCHEME = /^(https?:\/\/|mailto:)/i;
const FENCE = /^\s{0,3}(`{3,}|~{3,})/;

// Slack decodes only &amp; &lt; &gt;. A raw > ends the link and | splits url from text.
const escapeText = (s) =>
  s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
const escapeUrl = (s) =>
  s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "%3C")
    .replaceAll(">", "%3E")
    .replaceAll("|", "%7C");

function slackLink(source, at) {
  const link = readLink(source, at);
  const href = link?.href.replace(/^<(.*)>$/, "$1");
  if (!href || !SLACK_SCHEME.test(href)) return null;
  const text = link.label.trim() || href;
  return { out: `<${escapeUrl(href)}|${escapeText(text)}>`, next: link.next };
}

// A backslash escape or a code span (a backtick run to the next equal run) is copied as is.
function literalEnd(line, i) {
  if (line[i] === "\\") return i + 2;
  if (line[i] !== "`") return -1;
  const run = /^`+/.exec(line.slice(i))[0];
  const end = line.indexOf(run, i + run.length);
  return end === -1 ? i + run.length : end + run.length;
}

function convertLine(line) {
  let out = "";
  let i = 0;
  while (i < line.length) {
    const stop = literalEnd(line, i);
    const link = stop === -1 && line[i] === "[" ? slackLink(line, i) : null;
    const next = link?.next ?? (stop === -1 ? i + 1 : stop);
    out += link?.out ?? line.slice(i, next);
    i = next;
  }
  return out;
}

export function slackLinks(body) {
  let fence = null;
  return body
    .split("\n")
    .map((line) => {
      const marker = FENCE.exec(line)?.[1];
      if (fence) {
        if (marker && marker[0] === fence[0] && marker.length >= fence.length)
          fence = null;
        return line;
      }
      if (marker) {
        fence = marker;
        return line;
      }
      return convertLine(line);
    })
    .join("\n");
}
