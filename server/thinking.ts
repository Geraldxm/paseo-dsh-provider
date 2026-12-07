import type { AcpTransformer } from "@getpaseo/plugin/server/acp";
import type { ProviderModel, ProviderThinkingOption } from "@getpaseo/plugin/server/provider";

/**
 * Reasoning effort between DeepSeek Harness and Paseo.
 *
 * The harness offers reasoning effort per model: a model with no declared default
 * lists a "Provider default" choice whose ACP value is the empty string, and a model
 * without reasoning lists no `reasoning_effort` option at all. Paseo rejects an empty
 * thinking option id (the whole catalogue fails to load), and a draft can still carry
 * the effort chosen for the previous model when the user switches to one without it.
 *
 * So the empty value travels as `default` on the Paseo side, which no harness level is
 * named, and an effort for a model that takes none is dropped instead of failing the
 * session: there is nothing to apply it to.
 */
export const DEFAULT_THINKING_ID = "default";

function optionId(id: string): string {
  return id === "" ? DEFAULT_THINKING_ID : id;
}

function options(list: readonly ProviderThinkingOption[] | undefined): ProviderThinkingOption[] | undefined {
  return list?.map((option) => (option.id === "" ? { ...option, id: DEFAULT_THINKING_ID } : option));
}

function model(entry: ProviderModel): ProviderModel {
  if (entry.thinkingOptions === undefined && entry.defaultThinkingOptionId === undefined) return entry;
  return {
    ...entry,
    thinkingOptions: options(entry.thinkingOptions),
    defaultThinkingOptionId: entry.defaultThinkingOptionId === undefined ? undefined : optionId(entry.defaultThinkingOptionId),
  };
}

export const dshThinking: AcpTransformer = {
  discover(catalog) {
    return {
      ...catalog,
      models: catalog.models.map(model),
      thinkingOptions: options(catalog.thinkingOptions),
      defaultThinkingOption: catalog.defaultThinkingOption === undefined ? undefined : optionId(catalog.defaultThinkingOption),
    };
  },

  config(state) {
    return {
      ...state,
      models: state.models.map(model),
      thinkingOptions: options(state.thinkingOptions) ?? [],
      thinkingOption: state.thinkingOption === undefined ? undefined : optionId(state.thinkingOption),
    };
  },

  async configure(change, context) {
    if (change.target !== "thinking") return "pass";
    if ((context.catalog().thinkingOptions ?? []).length === 0) return "handled";
    if (change.value !== DEFAULT_THINKING_ID) return "pass";
    await context.apply({ target: "thinking", value: "" });
    return "handled";
  },
};
