// fork:block-hidden-models: one policy for picker rows, agent selections and run start.
import {
  ANTIGRAVITY_DEFAULT_MODEL,
  type ModelSelection,
  type OrchestrationV2ProviderFailure,
  ProviderDriverKind,
  type ProviderInstanceId,
  ProviderSetupError,
  type ServerSettingsError,
  type ServerSettings,
  type ServerProvider,
} from "@t3tools/contracts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { normalizeModelSlug, readCustomModelEntries } from "@t3tools/shared/model";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";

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

const warned = new Set<string>();
const warnOnce = (instanceId: ProviderInstanceId, reason: string) => {
  const key = JSON.stringify([instanceId, reason]);
  if (warned.has(key)) return;
  warned.add(key);
  process.emitWarning(`Provider ${instanceId}: ${reason}`);
};

export const allowedModels = (settings: HiddenModelSettings, instanceId: ProviderInstanceId) => {
  const config = settings.providerInstances[instanceId]?.config;
  if (typeof config === "object" && config !== null && "allowedModels" in config) {
    const list = config.allowedModels;
    if (Array.isArray(list) && list.every((name): name is string => typeof name === "string"))
      return list;
    warnOnce(instanceId, "invalid allowedModels, refusing all models");
    return [];
  }
  if (["claudeAgent", "codex", "antigravity"].includes(driverOf(settings, instanceId))) {
    warnOnce(instanceId, "missing allowedModels, using hidden models");
  }
  return undefined;
};

const claudeBase = (driver: ProviderDriverKind, model: string) =>
  driver === CLAUDE_DRIVER_KIND && lower(model).endsWith(CLAUDE_1M_SUFFIX)
    ? model.slice(0, -CLAUDE_1M_SUFFIX.length)
    : undefined;

export const advertisedClaudeBase = (provider: ServerProvider, model: string) => {
  const base = claudeBase(provider.driver, model);
  if (!base) return;
  return (
    provider.models.find((row) => row.slug === base) ??
    provider.models.find((row) => row.aliases?.some((alias) => lower(alias) === lower(base)))
  );
};

const matchesList = (driver: ProviderDriverKind, list: readonly string[]) => {
  const allowed = new Set(list.map(lower));
  const matches = (name: string) =>
    allowed.has(lower(name)) || allowed.has(lower(staticModelSlug(driver, name)));
  return (name: string) => {
    const base = claudeBase(driver, name);
    return matches(name) || (base !== undefined && matches(base));
  };
};

export const capabilityProviders = (
  settings: HiddenModelSettings,
  providers: readonly ServerProvider[],
) =>
  providers.map((provider) => {
    const list = allowedModels(settings, provider.instanceId);
    if (list === undefined) return provider;
    const matches = matchesList(provider.driver, list);
    return { ...provider, models: provider.models.filter((row) => matches(row.slug)) };
  });

type WorkspaceHistory = Map<
  ProviderInstanceId,
  {
    readonly slugs: readonly string[];
    readonly source: string | undefined;
    readonly stamp: string | undefined;
  }
>;

/** Keep saved selections resolvable. Only the client copy loses unlisted custom definitions. */
export const presentModels = (
  settings: ServerSettings,
  providers: readonly ServerProvider[],
  history?: WorkspaceHistory,
) => {
  const providerInstances = { ...settings.providerInstances };
  const providerModelPreferences = { ...settings.providerModelPreferences };
  const presented = providers.map((provider) => {
    const { instanceId } = provider;
    const list = allowedModels(settings, instanceId);
    if (list === undefined) return provider;
    const matches = matchesList(provider.driver, list);
    const hidden = new Set<string>();
    const rows = (models: ServerProvider["models"]) =>
      models.map((row) => {
        if (matches(row.slug)) return row;
        hidden.add(row.slug);
        return row.isCustom ? { ...row, isCustom: false } : row;
      });
    const models = rows(provider.models);
    const machineCount = hidden.size;
    const workspaceSnapshots = provider.workspaceSnapshots?.map((snapshot) =>
      snapshot.models ? { ...snapshot, models: rows(snapshot.models) } : snapshot,
    );
    // The client caches 32 folders, the registry only 16. Invalidate cached rows when
    // their last workspace drops out of the hidden preferences.
    const previous = history?.get(instanceId);
    const source = provider.workspaceRescannedAt;
    let stamp = previous?.source === source ? previous?.stamp : source;
    if (previous?.slugs.some((slug) => !hidden.has(slug))) {
      const scanned = workspaceSnapshots?.at(-1)?.checkedAt ?? provider.checkedAt;
      stamp = DateTime.formatIso(
        DateTime.makeUnsafe(
          Math.max(
            Date.parse(scanned),
            Date.parse(previous.stamp ?? provider.checkedAt) + 1,
            Date.parse(source ?? provider.checkedAt),
          ),
        ),
      );
    }
    history?.set(instanceId, { slugs: [...hidden].slice(machineCount), source, stamp });
    const preferences = providerModelPreferences[instanceId];
    const existing = preferences?.hiddenModels.filter((slug) => hidden.has(slug)) ?? [];
    providerModelPreferences[instanceId] = {
      modelOrder: preferences?.modelOrder ?? [],
      hiddenModels: [...new Set([...existing, ...hidden])],
    };
    return {
      ...provider,
      models,
      ...(workspaceSnapshots && { workspaceSnapshots }),
      ...(stamp !== undefined && { workspaceRescannedAt: stamp }),
      ...(provider.updateRequiredModels && {
        updateRequiredModels: provider.updateRequiredModels.filter((notice) =>
          matches(notice.slug),
        ),
      }),
    };
  });
  for (const instanceId of Object.keys(providerInstances) as ProviderInstanceId[]) {
    const instance = providerInstances[instanceId]!;
    const config = instance.config;
    if (
      typeof config !== "object" ||
      config === null ||
      !("customModels" in config) ||
      !Array.isArray(config.customModels)
    )
      continue;
    const list = allowedModels(settings, instanceId);
    if (list === undefined) continue;
    const matches = matchesList(instance.driver, list);
    const customModels = config.customModels.filter((entry) =>
      readCustomModelEntries([entry]).some((row) => matches(row.slug)),
    );
    providerInstances[instanceId] = { ...instance, config: { ...config, customModels } };
  }
  return {
    settings: {
      ...settings,
      providerInstances,
      providerModelPreferences:
        Object.keys(providerModelPreferences).length === 0
          ? settings.providerModelPreferences
          : providerModelPreferences,
    },
    providers: presented,
  };
};

// The fleet filter checks the model when Antigravity reports one on session setup or resume.
const usesAntigravityFilter = (config: unknown) => {
  if (typeof config !== "object" || config === null || !("binaryPath" in config)) return false;
  const path = config.binaryPath;
  return (
    path === "/run/t3-antigravity/agy" ||
    (typeof path === "string" &&
      path.toLowerCase() ===
        "c:\\users\\khair\\appdata\\local\\t3-server\\antigravity-filter\\current\\agy.exe")
  );
};

export const isModelHidden = (
  settings: HiddenModelSettings,
  instanceId: ProviderInstanceId,
  model: string,
  candidates: ReadonlyArray<string | undefined> = [],
): boolean => {
  const list = allowedModels(settings, instanceId);
  if (list !== undefined) {
    const driver = driverOf(settings, instanceId);
    const matches = matchesList(driver, list);
    if (driver === "antigravity" && model === ANTIGRAVITY_DEFAULT_MODEL) {
      const resolved = candidates.find((name) => name !== undefined);
      if (resolved !== undefined) return !matches(resolved);
      // A cold catalogue and the run-start backstop have no advertised default yet.
      return (
        list.length === 0 || !usesAntigravityFilter(settings.providerInstances[instanceId]?.config)
      );
    }
    return !matches(model) && !candidates.some((name) => name !== undefined && matches(name));
  }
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
  if (driver === CLAUDE_DRIVER_KIND && lower(model).endsWith(CLAUDE_1M_SUFFIX)) {
    const base = model.slice(0, -CLAUDE_1M_SUFFIX.length);
    if (builtIn.has(lower(staticModelSlug(driver, base)))) names.push(base);
  }
  return names
    .flatMap((name) => [name, staticModelSlug(driver, name)])
    .some((slug) => hidden.has(lower(slug)) && !custom.has(lower(slug)));
};

const hiddenModelMessage = (model: string) => `${model} is no longer allowed. Pick another model.`;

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

// Refresh replies and the settings subscription are independent RPCs. Queue preferences before
// returning rows, including workspace-only changes the provider stream strips before de-duplication.
type Providers = readonly ServerProvider[];
type Choices = Pick<ServerSettings, "providerModelPreferences">;

export const makePicker = Effect.fn("hiddenModels.makePicker")(function* (
  getSettings: Effect.Effect<ServerSettings, ServerSettingsError>,
  getProviders: Effect.Effect<Providers>,
) {
  const history: WorkspaceHistory = new Map();
  const changes = yield* PubSub.unbounded<Choices>();
  const clientSettings = (settings: ServerSettings) =>
    Effect.map(getProviders, (providers) => presentModels(settings, providers).settings);
  const publish = (providers: Providers) =>
    Effect.flatMap(getSettings, (settings) => {
      const view = presentModels(settings, providers, history);
      return PubSub.publish(changes, {
        providerModelPreferences: view.settings.providerModelPreferences,
      }).pipe(Effect.as(view.providers));
    });
  return {
    config: <A extends { currentSettings: ServerSettings; currentProviders: Providers }>(
      input: A,
    ) => {
      const view = presentModels(input.currentSettings, input.currentProviders, history);
      return { ...input, currentProviders: view.providers, currentSettings: view.settings };
    },
    settings: Effect.flatMap(getSettings, clientSettings),
    clientSettings,
    publish,
    refresh: (providers: Providers, instanceId?: ProviderInstanceId) =>
      providers.length === 0
        ? Effect.succeed(providers)
        : publish(providers).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderSetupError({
                  instanceId: instanceId ?? providers[0]!.instanceId,
                  operation: "refresh-models",
                  detail: "Unable to read server settings.",
                  cause,
                }),
            ),
          ),
    subscribe: PubSub.subscribe(changes).pipe(
      Effect.map(
        (subscription) => (initial: ServerSettings) => (updates: Stream.Stream<ServerSettings>) =>
          pickerSettings(initial, updates, Stream.fromSubscription(subscription)),
      ),
    ),
  };
});

// A refresh only changes preferences. It must never restore an earlier settings snapshot.
const pickerSettings = (
  initial: ServerSettings,
  updates: Stream.Stream<ServerSettings>,
  choices: Stream.Stream<Choices>,
) =>
  Stream.merge(updates, choices).pipe(
    Stream.mapAccum(
      () => initial,
      (current, update): readonly [ServerSettings, readonly ServerSettings[]] => {
        if ("providerInstances" in update) return [update, [update]];
        if (Equal.equals(current.providerModelPreferences, update.providerModelPreferences))
          return [current, []];
        const next = { ...current, ...update };
        return [next, [next]];
      },
    ),
  );
