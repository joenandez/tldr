// Optional integration: Subspace's Codex lifecycle hooks. When a Codex hooks file
// already holds one of these scripts for an event, tldr's hook joins that group
// instead of adding a second one. Matched by substring of the hook command.
export const CODEX_LIFECYCLE_COMPOSE_PATTERNS = Object.freeze({
  SessionStart: Object.freeze(["subspace-codex-session-start.sh"]),
  Stop: Object.freeze(["subspace-codex-stop-lifecycle.sh"]),
});
