// The claimed message's effect and conversation reason, for a cross-host connector
// (delivery.claim-effect.v1). Both come from columns the claim projection already selects;
// an open's obligation is the root it created. Additive: a consumer of named fields is unaffected.

const EFFECT_FIELDS = ["outcome", "completion_mode", "reason", "source"];

function effectProjection(effectPayload) {
  const { declaration, created } = JSON.parse(effectPayload ?? "{}");
  if (typeof declaration?.type !== "string") return null;
  const effect = {
    type: declaration.type,
    obligation_id: declaration.obligation_id ?? created?.root_id ?? null,
  };
  for (const field of EFFECT_FIELDS)
    if (typeof declaration[field] === "string")
      effect[field] = declaration[field];
  return effect;
}

function parsedOrNull(parse) {
  try {
    return parse();
  } catch {
    return null; // historical rows may hold malformed JSON; they project nothing, never an invented value
  }
}

export function addEffectFields(message, delivery) {
  const reason = parsedOrNull(
    () => JSON.parse(delivery.conversation_metadata ?? "{}")?.reason,
  );
  if (typeof reason === "string" && reason.trim().length > 0)
    message.conversation_reason = reason;
  const effect = parsedOrNull(() => effectProjection(delivery.effect_payload));
  if (effect) message.effect = effect;
}
