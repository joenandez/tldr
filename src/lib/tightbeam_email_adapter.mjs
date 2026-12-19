import {
  causeOf,
  completeDelivered,
  failWithCause,
  handedBack,
  logReplyParentExit,
  releaseWithCause,
  settleSendFailure,
} from "./tightbeam_email_claim_exit.mjs";
import { decideReplyParent } from "./tightbeam_email_reply_parent.mjs";

function outboundKey(deliveryId) {
  return `tldr-tightbeam-delivery-${deliveryId}`;
}

function canonicalEmailRow(claim, providerThread) {
  const message = claim.message;
  const metadata = { ...(message.metadata || {}) };
  const subject =
    typeof metadata.subject === "string" ? metadata.subject : null;
  delete metadata.subject;
  if (
    typeof message.sender_runtime === "string" &&
    message.sender_runtime.length > 0
  ) {
    metadata.originator_runtime = message.sender_runtime;
  }
  if (
    typeof message.sender_session_id === "string" &&
    message.sender_session_id.length > 0
  ) {
    metadata.originator_session_id = message.sender_session_id;
  }
  return {
    message_id: claim.message_id,
    thread_id: message.conversation_id,
    kind: providerThread ? "reply" : "message",
    subject,
    body: message.body,
    metadata,
    idempotency_key: outboundKey(claim.delivery_id),
  };
}

function validClaim(claim) {
  return (
    claim &&
    typeof claim.delivery_id === "string" &&
    typeof claim.message_id === "string" &&
    typeof claim.token === "string" &&
    typeof claim.reply_binding === "string" &&
    claim.reply_binding.length > 0 &&
    typeof claim.message?.conversation_id === "string" &&
    typeof claim.message?.body === "string"
  );
}

export function createTightbeamEmailAdapter({ channel, send } = {}) {
  if (
    typeof channel?.claimEmailDelivery !== "function" ||
    typeof channel?.findProviderThreadByConversation !== "function" ||
    typeof channel?.recordReplyBinding !== "function" ||
    typeof channel?.recordProviderAcceptance !== "function" ||
    typeof channel?.completeEmailDelivery !== "function" ||
    typeof channel?.releaseEmailDelivery !== "function" ||
    typeof send !== "function"
  ) {
    throw new TypeError("Tightbeam email adapter dependencies are incomplete");
  }

  async function deliverOnce({
    tier,
    sendContext = {},
    afterProviderAccepted,
    afterReplyBindingRecorded,
    afterProviderRecorded,
  } = {}) {
    const claimed = await channel.claimEmailDelivery({ tier });
    if (claimed?.ok !== true) return claimed;
    const claim = claimed.claim;
    if (!validClaim(claim)) {
      // A structurally invalid claim must never sit until its lease expires:
      // complete it as failed so Tightbeam can hand the delivery id back out
      // to a caller that will not repeat the same dead work forever.
      if (
        typeof claim?.delivery_id === "string" &&
        typeof claim?.token === "string"
      ) {
        await failWithCause(
          { channel, claim, startedAt: Date.now() },
          "invalid_claimed_delivery",
        );
        return {
          ok: false,
          delivery_id: claim.delivery_id,
          error: "invalid_claimed_delivery",
          retryable: false,
        };
      }
      throw Object.assign(
        new TypeError("Tightbeam returned an invalid claimed delivery"),
        { code: "invalid_claimed_delivery" },
      );
    }
    const exit = { channel, claim, startedAt: Date.now() };
    try {
      return await deliverClaim(exit, {
        sendContext,
        afterProviderAccepted,
        afterReplyBindingRecorded,
        afterProviderRecorded,
      });
    } catch (error) {
      // Any throw while the claim is held (binding, reply parent, acceptance, record) hands it
      // back with its cause, then still surfaces to the lane as before.
      if (!handedBack.has(error))
        await releaseWithCause(exit, causeOf(error, "consumer_threw"));
      throw error;
    }
  }

  // The copy's send, or the result that settled it instead (a reply-parent skip or deferral, or a
  // failed send handed back or failed with its cause).
  async function sendOrSettle(exit, sendContext) {
    const { claim } = exit;
    const { result: settled, providerThread } = await decideReplyParent(
      channel,
      claim,
    );
    if (settled) {
      logReplyParentExit(exit, settled);
      return { result: settled };
    }
    try {
      const provider = await send(canonicalEmailRow(claim, providerThread), {
        ...sendContext,
        ...(providerThread ? { tightbeamProviderParent: providerThread } : {}),
      });
      return { provider };
    } catch (error) {
      return { result: await settleSendFailure(exit, error) };
    }
  }

  async function deliverClaim(
    exit,
    {
      sendContext,
      afterProviderAccepted,
      afterReplyBindingRecorded,
      afterProviderRecorded,
    },
  ) {
    const { claim } = exit;
    await channel.recordReplyBinding({ delivery: claim });
    await afterReplyBindingRecorded?.({ claim });
    const accepted = await channel.findProviderAcceptanceByDelivery?.(
      claim.delivery_id,
    );
    if (accepted) return completeDelivered(exit);
    const { result, provider } = await sendOrSettle(exit, sendContext);
    if (result) return result;
    if (
      typeof provider?.external_id !== "string" ||
      typeof provider?.external_thread_id !== "string"
    ) {
      throw new TypeError(
        "email provider accepted without durable identifiers",
      );
    }
    await afterProviderAccepted?.({ claim, provider });
    await channel.recordProviderAcceptance({ delivery: claim, provider });
    await afterProviderRecorded?.({ claim, provider });
    return completeDelivered(exit);
  }

  return Object.freeze({ deliverOnce });
}
