// fork:block-hidden-models: a model hidden in the picker is refused to agents and at run start.
import {
  type ModelSelection,
  type OrchestrationV2ProviderFailure,
  ProviderDriverKind,
  type ProviderInstanceId,
  type ServerSettings,
} from "@t3tools/contracts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { normalizeModelSlug, readCustomModelEntries } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";

import { BUNDLED_CLAUDE_MODEL_CATALOG, resolveClaudeModelSlug } from "./ClaudeModelCatalog.ts";
import { BUNDLED_MODEL_MANIFEST } from "./ModelManifest.ts";

type HiddenModelSettings = Pick<ServerSettings, "providerInstances" | "providerModelPreferences">;

const CLAUDE_DRIVER_KIND = ProviderDriverKind.make("claudeAgent");
const CLAUDE_1M_SUFFIX = "[1m]";

const lower = (slug: string) => slug.toLowerCase();

/** A default instance's id is its driver. */
const driverOf = (settings: HiddenModelSettings, instanceId: ProviderInstanceId) =>
  settings.providerInstances[instanceId]?.driver ?? ProviderDriverKind.make(instanceId);

/** The slug `model` runs as, from the bundled catalogs only. */
const staticModelSlug = (driver: ProviderDriverKind, model: string): string =>
  driver === CLAUDE_DRIVER_KIND
    ? resolveClaudeModelSlug(BUNDLED_CLAUDE_MODEL_CATALOG, model)
    : (normalizeModelSlug(model, driver) ?? model);

/** The driver's bundled models, lower-cased: their rows win over a custom entry of the same slug. */
const builtInSlugs = (driver: ProviderDriverKind): ReadonlySet<string> =>
  new Set(
    [
      ...(BUNDLED_MODEL_MANIFEST.providers?.[driver]?.models ?? []).map((model) => model.slug),
      ...(driver === CLAUDE_DRIVER_KIND
        ? BUNDLED_CLAUDE_MODEL_CATALOG.models.map((entry) => entry.model.slug)
        : []),
    ].map(lower),
  );

/**
 * Hidden when the name as given, a slug it resolves to, or one of `candidates` (the provider's own
 * reading of it) is in the instance's hidden list, ignoring case. A custom model that is not a
 * built-in is always its own row. A built-in Claude model's `[1m]` name runs as that model, unless
 * the provider lists the `[1m]` name as its own row.
 */
export const isModelHidden = (
  settings: HiddenModelSettings,
  instanceId: ProviderInstanceId,
  model: string,
  candidates: ReadonlyArray<string | undefined> = [],
): boolean => {
  const hidden = new Set(
    (settings.providerModelPreferences?.[instanceId]?.hiddenModels ?? []).map(lower),
  );
  if (hidden.size === 0) return false;
  const driver = driverOf(settings, instanceId);
  const builtIn = builtInSlugs(driver);
  const config = settings.providerInstances[instanceId]?.config as
    | { readonly customModels?: unknown }
    | undefined;
  const custom = new Set(
    readCustomModelEntries(config?.customModels)
      .map((entry) => lower(entry.slug))
      .filter((slug) => !builtIn.has(slug)),
  );
  if (custom.has(lower(model))) return false;
  const names = [model, ...candidates.filter((name) => name !== undefined)];
  if (
    driver === CLAUDE_DRIVER_KIND &&
    lower(model).endsWith(CLAUDE_1M_SUFFIX) &&
    !candidates.some((name) => name !== undefined && lower(name) === lower(model))
  ) {
    const base = model.slice(0, -CLAUDE_1M_SUFFIX.length);
    if (builtIn.has(lower(staticModelSlug(driver, base)))) names.push(base);
  }
  return names
    .flatMap((name) => [name, staticModelSlug(driver, name)])
    .some((slug) => hidden.has(lower(slug)) && !custom.has(lower(slug)));
};

export const hiddenModelMessage = (model: string) =>
  `${model} is no longer allowed. Pick another model.`;

/**
 * Run start, after the account commands: true when the run was settled here, either refused
 * (`refuse`) or with settings that could not be read (`unreadable`). A start that will be retried
 * fails with the settings error instead. A validation_error, so the pilot does not hop.
 */
export const refuseHiddenModelAtStart = Effect.fn("hiddenModels.refuseHiddenModelAtStart")(
  function* <E, E1, R1, E2, R2>(input: {
    readonly settings: Effect.Effect<HiddenModelSettings, E>;
    readonly selection: Pick<ModelSelection, "instanceId" | "model">;
    readonly willRetry: boolean;
    readonly unreadable: (error: E) => Effect.Effect<void, E1, R1>;
    readonly refuse: (failure: OrchestrationV2ProviderFailure) => Effect.Effect<void, E2, R2>;
  }): Effect.fn.Return<boolean, E | E1 | E2, R1 | R2> {
    const result = yield* Effect.result(input.settings);
    if (result._tag === "Failure") {
      if (input.willRetry) return yield* Effect.fail(result.failure);
      yield* input.unreadable(result.failure);
      return true;
    }
    const { instanceId, model } = input.selection;
    if (!isModelHidden(result.success, instanceId, model)) return false;
    yield* input.refuse(
      makeProviderFailure({
        class: "validation_error",
        code: "model_hidden",
        message: hiddenModelMessage(model),
      }),
    );
    return true;
  },
);

/** A user's steer applies its model to the live turn without passing run start. */
export const refuseHiddenModelSteer = <E, F>(
  settings: Effect.Effect<HiddenModelSettings, E>,
  selection: Pick<ModelSelection, "instanceId" | "model">,
  refusal: (message: string) => F,
): Effect.Effect<void, E | F> =>
  Effect.flatMap(settings, (current) =>
    isModelHidden(current, selection.instanceId, selection.model)
      ? Effect.fail(refusal(hiddenModelMessage(selection.model)))
      : Effect.void,
  );
