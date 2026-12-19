// The `status --work` text view (moved out of agent_commands.mjs, which may not grow).

import { channelStates } from "./channel_outcome.mjs";
import { proxyDisplay } from "./remote_address.mjs";

const shortId = (id) => {
  const unprefixed = String(id).replace(/^[^_]+_/, "");
  return unprefixed.length <= 8 ? unprefixed : unprefixed.slice(0, 8);
};

function holderLabel(holder) {
  if (!holder) return "nobody";
  if (holder.never_started)
    return `${holder.runtime ?? "session"} (never started)`;
  const state =
    holder.session_state === "stopped" && holder.resumable
      ? "stopped · resumable"
      : (holder.session_state ?? holder.endpoint_state);
  return `${proxyDisplay(holder.session_id) ?? `${holder.runtime ?? "session"} ${holder.short_id ?? shortId(holder.session_id ?? holder.endpoint_id)}`}${state ? ` (${state})` : ""}`;
}

/** The `status --work` text view: one headline, then one plain line per known field. */
export function renderWorkStatus(result) {
  const channels =
    Array.isArray(result.channel_deliveries) &&
    result.channel_deliveries.length > 0
      ? channelStates(result.channel_deliveries)
      : null;
  const fields = [
    ["work_id", result.work_id],
    ["parent_work_id", result.parent_work_id],
    ["holder", holderLabel(result.holder)],
    ["waiting_on", result.waiting_on],
    ["delivery_step", result.delivery_step],
    ["launch_failure", result.launch_failure?.message],
    [
      "pending_offer",
      result.pending_offer
        ? `${result.pending_offer.delegation_id} (offered to you; receive it, then accept or decline)`
        : null,
    ],
    ["accept_command", result.accept_command],
    ["decline_command", result.decline_command],
    ["message_id", result.message_id],
    ["delivery_wait", result.delivery_wait],
    ["delivery_check_error", result.delivery_check_error],
    ["holder_lookup_error", result.holder_lookup_error],
    ["channel_deliveries", channels],
    ["next_action", result.next_action],
    ["guidance", result.guidance],
  ];
  const headline =
    result.confirmation ??
    `Work ${String(result.work_status ?? "unknown").replaceAll("_", " ")}`;
  return [
    headline,
    ...fields
      .filter(([, value]) => value !== undefined && value !== null)
      .map(([key, value]) => `${key}: ${value}`),
  ].join("\n");
}
