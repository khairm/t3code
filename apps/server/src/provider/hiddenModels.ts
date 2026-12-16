// fork:block-hidden-models: a model hidden in the picker is refused to agents and at run start.
import {
  ProviderDriverKind,
  type ProviderInstanceId,
  type ServerSettings,
} from "@t3tools/contracts";
import { normalizeModelSlug, readCustomModelEntries } from "@t3tools/shared/model";

import { BUNDLED_CLAUDE_MODEL_CATALOG, resolveClaudeModelSlug } from "./ClaudeModelCatalog.ts";

type HiddenModelSettings = Pick<ServerSettings, "providerInstances" | "providerModelPreferences">;

const CLAUDE_DRIVER_KIND = ProviderDriverKind.make("claudeAgent");

/** The slug `model` runs as, from the bundled catalogs only; a default instance's id is its driver. */
export const staticModelSlug = (
  settings: HiddenModelSettings,
  instanceId: ProviderInstanceId,
  model: string,
): string => {
  const driver =
    settings.providerInstances[instanceId]?.driver ?? ProviderDriverKind.make(instanceId);
  return driver === CLAUDE_DRIVER_KIND
    ? resolveClaudeModelSlug(BUNDLED_CLAUDE_MODEL_CATALOG, model)
    : (normalizeModelSlug(model, driver) ?? model);
};

/**
 * Hidden when the name as given, or a slug it resolves to, is in the instance's hidden list and is
 * not one of its custom models. A custom name is always its own row.
 */
export const isModelHidden = (
  settings: HiddenModelSettings,
  instanceId: ProviderInstanceId,
  model: string,
  listedSlug?: string,
): boolean => {
  const hidden = settings.providerModelPreferences?.[instanceId]?.hiddenModels ?? [];
  if (hidden.length === 0) return false;
  const config = settings.providerInstances[instanceId]?.config as
    | { readonly customModels?: unknown }
    | undefined;
  const custom = new Set(readCustomModelEntries(config?.customModels).map((entry) => entry.slug));
  if (custom.has(model)) return false;
  return [model, staticModelSlug(settings, instanceId, model), listedSlug].some(
    (slug) => slug !== undefined && hidden.includes(slug) && !custom.has(slug),
  );
};
