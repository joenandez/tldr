import path from "node:path";
import { codexHooksPluginSeam } from "./codex_hooks_bundle.mjs";
import { expectedCodexPluginTrust } from "./codex_plugin_trust.mjs";
import { codexPluginBundleFingerprint } from "./codex_plugin_trust.mjs";
import { pluginHookVerdict } from "./codex_hooks_verdict.mjs";
import { removeLegacyCodexHooks } from "./codex_legacy_hooks_transaction.mjs";

export function frozenCodexHooksHealthy(answer, codexHome) {
  if (answer?.source !== "codex") return false;
  const { pluginId, cacheDir, fingerprint } = codexHooksPluginSeam({
    codexHome,
  });
  const hookFile = path.join(cacheDir, ".codex-plugin", "hooks", "hooks.json");
  const expected = expectedCodexPluginTrust(codexHome, hookFile);
  if (
    !expected?.length ||
    codexPluginBundleFingerprint(cacheDir) !== fingerprint ||
    answer.config?.plugins?.[pluginId]?.enabled === false
  )
    return false;
  const verdict = pluginHookVerdict(answer.hooks, {
    pluginId,
    cacheDir,
    expectedKeys: expected.map((entry) => entry.key),
  });
  return verdict.missing.length === 0 && verdict.untrusted.length === 0;
}

export function frozenCodexHooksPluginActive(answer) {
  const entry = answer?.config?.plugins?.["tldr-hooks@tldr-hooks-local"];
  return Boolean(entry && typeof entry === "object" && entry.enabled !== false);
}

export { removeLegacyCodexHooks };
