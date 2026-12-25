// How a launch_failure projection's reason reads to the sender (agent_threads.mjs launchFailureNotice).

// F34: a resume the daemon ended on purpose because another app holds the
// session. The session is fine and the message is unread, so the copy says
// where the message is and what to do, instead of "not delivered".
export const HOSTED_FAILURE_COPY = {
  codex_host_unknown: {
    reason: "could not tell whether the session is open in another app",
    next: "Send again to retry.",
  },
  codex_queue_refused: {
    reason: "the session is open in another app that cannot take the message",
    next: "Close it there, then send again.",
  },
  codex_queue_failed: {
    reason:
      "the session is open in another app and the message could not be queued to it",
    next: "Send again to retry.",
  },
};

// One plain phrase per scheduling HOLD_REASONS entry (scheduled_resume.mjs); an unknown reason prints its code.
const HOLD_COPY = {
  index_corrupt: "its saved session record is damaged",
  ambiguous: "more than one saved run claims this session",
  binding_incomplete: "its saved launch settings are incomplete",
  identity_unconfirmed: "its session identity was never confirmed",
  revoked: "its schedule or agent home is no longer approved",
  home_changed: "its agent home changed",
  cwd_changed: "its working folder changed",
  runtime_changed: "its runtime changed",
  defaults_changed: "its approved defaults changed",
  permission_not_approved:
    "its saved permission mode is not approved for an unattended resume",
  not_run_root: "it is not the root session of its run",
};

const heldText = (code) =>
  HOLD_COPY[code]
    ? `held: ${HOLD_COPY[code]} (${code})`
    : `held: ${code ?? "unknown reason"}`;

export function failureReasonText(failure) {
  if (failure.reason === "scheduled_resume_held")
    return heldText(failure.hold_reason);
  return (
    HOSTED_FAILURE_COPY[failure.reason]?.reason ??
    failure.reason.replaceAll("_", " ")
  );
}
