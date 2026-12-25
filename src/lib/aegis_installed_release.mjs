import { execFile } from "node:child_process";

// The first Aegis package release whose broker and bridge answer inbox_key_safe. The one
// literal: scripts/lib/aegis_release_config.mjs re-exports it beside TLDR_AGENT_RELEASE, the release
// the builder stamps, and tests/test_aegis_inbox_key_release.mjs asserts the stamp is not below it.
export const INBOX_KEY_MIN_RELEASE = "1.1.2";

const tuple = (version) => {
  const match = /^(\d+)\.(\d+)\.(\d+)$/u.exec(version ?? "");
  return match ? match.slice(1).map(Number) : null;
};

/** true/false by numeric comparison, null when either side is not x.y.z. */
export function releaseAtLeast(version, minimum) {
  const [a, b] = [tuple(version), tuple(minimum)];
  if (!a || !b) return null;
  const at = a.findIndex((part, i) => part !== b[i]);
  return at === -1 || a[at] > b[at];
}

/**
 * The installed package's release, from its receipt (the same pkgutil receipt the Starport lifecycle
 * checks), or null when it cannot be read. One short process; callers cache it.
 */
export function readInstalledAegisRelease({
  arch = process.arch,
  run = execFile,
} = {}) {
  const id = `ai.codename.aegis.${arch === "arm64" ? "arm64" : "x86_64"}`;
  return new Promise((resolve) => {
    run(
      "/usr/sbin/pkgutil",
      ["--pkg-info", id],
      { timeout: 5_000, encoding: "utf8" },
      (error, stdout) => {
        const version = /^version:\s*(\S+)\s*$/mu.exec(stdout ?? "")?.[1];
        resolve(error || !tuple(version) ? null : version);
      },
    );
  });
}
