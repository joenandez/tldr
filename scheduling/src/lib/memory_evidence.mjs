export function memoryEvidence({
  requestedMode = "read+write",
  effectiveMode = "off",
  reason = "no_provider",
  cwd = null,
  workspace = null,
  notes = [],
} = {}) {
  return {
    requested_mode: requestedMode,
    effective_mode: effectiveMode,
    reason,
    workspace,
    read: effectiveMode === "read+write",
    write: effectiveMode === "read+write",
    context_cwd: cwd,
    notes,
  };
}
