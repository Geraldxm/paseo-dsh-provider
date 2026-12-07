import { runAcpProvider } from "@getpaseo/plugin/server/acp";
import type { ProviderRegistration } from "@getpaseo/plugin/server/provider";
import { createDshConnector } from "./connector";
import { dshLaunch } from "./desktop-providers";
import { dshThinking } from "./thinking";
import { dshTools } from "./tools";

/**
 * DeepSeek Harness as an ACP provider.
 *
 * The connector owns the harness process, so this plugin carries no machine-specific
 * path: `dsh --profile acp` is spawned from PATH, and `agents.providers.dsh` in
 * `~/.paseo/config.json` can replace the command or add environment. The profile is
 * created from the shipped template on first launch and shares `~/.dsh` credentials
 * with the desktop app, so the provider needs no key of its own. Model providers added
 * in the desktop app are layered on at launch (see `desktop-providers.ts`).
 */
export function createDshProvider(): ProviderRegistration {
  const registration = runAcpProvider({
    id: "dsh",
    label: "DeepSeek Harness",
    description: "DeepSeek Harness over ACP (`dsh --profile acp`)",
    icon: "icon.svg",
    connector: createDshConnector(),
    transformers: [dshTools, dshThinking],
    // Reasoning effort is per model in the harness (a hand-declared model without
    // `reasoningEfforts` has none), so read each model's own levels instead of
    // giving every model the opening model's.
    acpOptions: { startupTimeoutMs: 20_000, perModelThinkingOptions: true },
  });
  return {
    ...registration,
    // A new key whenever the command, its environment or the inherited provider list
    // changes, so Paseo discovers models again instead of serving the old catalogue.
    async getCatalogCacheKey() {
      return dshLaunch().catalogKey;
    },
  };
}
