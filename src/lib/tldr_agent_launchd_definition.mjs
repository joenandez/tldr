import { dirname, join } from "node:path";

export function xmlEscape(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

// Launchd holds this file open for the daemon and its children. It cannot rotate it, so
// maintainTldrAgentDiagnostics trims it in place (tldr_agent_diagnostics.mjs).
export const daemonStderrPath = (home) =>
  join(home, "logs", "daemon.stderr.log");

// Unset ProcessType means launchd throttles CPU and I/O; Interactive is the only
// unthrottled value (ac-jfv.121).
export function renderTldrAgentProductionPlist({
  schedulerScriptPath,
  home,
  statusPort,
  nodePath = process.execPath,
  tightbeamBin = null,
  tightbeamStateRoot = null,
}) {
  const daemonScript = join(dirname(schedulerScriptPath), "helm-daemon.mjs");
  const runtimePath = `${dirname(nodePath)}:/usr/bin:/bin:/usr/sbin:/sbin`;
  return `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>ai.tldr-agent.daemon</string>
<key>ProgramArguments</key><array>
<string>${xmlEscape(nodePath)}</string><string>${xmlEscape(daemonScript)}</string>
</array><key>RunAtLoad</key><true/><key>KeepAlive</key><true/>
<key>ProcessType</key><string>Interactive</string>
<key>EnvironmentVariables</key><dict>
<key>TLDR_AGENT_HOME</key><string>${xmlEscape(home)}</string>
<key>HELM_HOME</key><string>${xmlEscape(home)}</string>
<key>TLDR_AGENT_DAEMON_MODE</key><string>poll-only</string>
<key>HELM_CANONICAL_SQLITE</key><string>1</string>
<key>HELM_STATUS_PORT</key><string>${statusPort}</string>
<key>PATH</key><string>${xmlEscape(runtimePath)}</string>
${tightbeamBin ? `<key>TIGHTBEAM_BIN</key><string>${xmlEscape(tightbeamBin)}</string>` : ""}
${tightbeamStateRoot ? `<key>TIGHTBEAM_STATE_ROOT</key><string>${xmlEscape(tightbeamStateRoot)}</string>` : ""}
</dict>
<key>StandardOutPath</key><string>/dev/null</string>
<key>StandardErrorPath</key><string>${xmlEscape(daemonStderrPath(home))}</string>
</dict></plist>
  `;
}
