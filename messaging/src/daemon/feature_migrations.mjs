// Migrations 33 and later, split out of schema.mjs (grandfathered, ratchet-only): add the next one here.
import { applySupersessionMigration } from "./supersession.mjs";
import { applyConversationEventsMigration } from "./conversation_events.mjs";

export const FEATURE_MIGRATIONS = [
  { schemaVersion: 33, apply: applySupersessionMigration }, // work_supersessions, the operator's old-work -> new-work links (see supersession.mjs)
  { schemaVersion: 34, apply: applyConversationEventsMigration }, // conversation_events + conversation_event_heads (see conversation_events.mjs)
];
