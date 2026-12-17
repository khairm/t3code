// fork:block-hidden-models: the model checks every MCP route that picks a model shares.
import {
  type ModelSelection,
  OrchestratorMcpFailure,
  type ProviderOptionSelection,
  type RuntimeMode,
  type ScheduledTask,
  type ServerProvider,
  type ServerSettings,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ProjectService from "../project/ProjectService.ts";
import { legacyAntigravityFamily } from "../provider/acp/AntigravityAcpSupport.ts";
import { isModelHidden } from "../provider/hiddenModels.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import { providerOptionDescriptors, refuseAgentModePick } from "./delegatedTaskModes.ts";
import {
  advertisedModel,
  antigravitySuffixedModel,
  LISTED_MODEL_LIMIT,
  modelCatalogSwitchedByOptions,
  requireAdvertisedModel,
  validateModelOptions,
  visibleModels,
  withWorkspaceModels,
} from "./OrchestratorMcpService.ts";

/** Not `model_unavailable`: that code makes callers refresh the provider and retry. */
export const requireVisibleModel = (
  settings: ServerSettings,
  selection: Pick<ModelSelection, "instanceId" | "model">,
  provider?: ServerProvider,
): Effect.Effect<void, OrchestratorMcpFailure> => {
  const { instanceId, model } = selection;
  const listed = provider === undefined ? undefined : advertisedModel(provider, model);
  // Antigravity 1.3 IDs name a listed family plus a thinking level.
  const family =
    provider === undefined || listed !== undefined || provider.driver !== "antigravity"
      ? undefined
      : (antigravitySuffixedModel(provider, model)?.model ??
        legacyAntigravityFamily(
          provider.models.map((candidate) => candidate.slug),
          model,
        ));
  if (!isModelHidden(settings, instanceId, model, [listed?.slug, family])) return Effect.void;
  const visible =
    provider === undefined
      ? []
      : visibleModels(provider, settings.providerModelPreferences?.[instanceId]).map(
          (candidate) => candidate.slug,
        );
  const named =
    visible.length === 0
      ? ""
      : ` Visible models: ${visible.slice(0, LISTED_MODEL_LIMIT).join(", ")}${
          visible.length > LISTED_MODEL_LIMIT
            ? ` and ${visible.length - LISTED_MODEL_LIMIT} more`
            : ""
        }.`;
  return Effect.fail(
    new OrchestratorMcpFailure({
      code: "capability_denied",
      message: `Model ${model} is hidden on ${instanceId}, so agents cannot use it.${named}`,
    }),
  );
};

export const readAgentSettings = ServerSettingsService.ServerSettingsService.pipe(
  Effect.flatMap((service) => service.getSettings),
  Effect.tapError((error) => Effect.logWarning("mcp.agent-settings-read-failed", { error })),
  Effect.mapError(
    () =>
      new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: "Unable to read server settings.",
      }),
  ),
);

/** The hidden check with the current settings and, when registered, the provider's own list. */
export const checkVisibleModel = Effect.fn("mcp.checkVisibleModel")(function* (
  selection: Pick<ModelSelection, "instanceId" | "model">,
) {
  const settings = yield* readAgentSettings;
  const provider = (yield* (yield* ProviderRegistry.ProviderRegistry).getProviders).find(
    (candidate) => candidate.instanceId === selection.instanceId,
  );
  yield* requireVisibleModel(settings, selection, provider);
});

/**
 * Checks a model an agent picks for a thread against the folder's provider snapshot and returns
 * the selection to dispatch. An unlisted model refreshes the folder's snapshot once.
 */
export const validateAgentModelSelection = Effect.fn("mcp.validateAgentModelSelection")(
  function* (input: {
    readonly selection: ModelSelection;
    readonly cwd: string | undefined;
    readonly callerRuntimeMode: RuntimeMode;
    readonly held: ReadonlyArray<ProviderOptionSelection> | undefined;
  }) {
    const { selection, cwd } = input;
    const { instanceId } = selection;
    const settings = yield* readAgentSettings;
    const registry = yield* ProviderRegistry.ProviderRegistry;
    const validate = Effect.fn("mcp.validateAgentModelSelection.snapshot")(function* (
      providers: ReadonlyArray<ServerProvider>,
    ): Effect.fn.Return<ModelSelection, OrchestratorMcpFailure> {
      const provider = withWorkspaceModels(providers, cwd).find(
        (candidate) => candidate.instanceId === instanceId,
      );
      yield* refuseAgentModePick({
        callerRuntimeMode: input.callerRuntimeMode,
        picked: selection.options,
        descriptors: providerOptionDescriptors(provider),
        held: input.held,
      });
      const suffixed =
        provider === undefined ? undefined : antigravitySuffixedModel(provider, selection.model);
      const model = suffixed?.model ?? selection.model;
      const options =
        suffixed === undefined || selection.options?.length === 0
          ? selection.options
          : [
              ...new Map(
                [suffixed.thinking, ...(selection.options ?? [])].map((option) => [
                  option.id,
                  option,
                ]),
              ).values(),
            ];
      for (const name of new Set([selection.model, model])) {
        yield* requireVisibleModel(settings, { instanceId, model: name }, provider);
      }
      if (provider === undefined) return selection;
      const optionCatalogModel = modelCatalogSwitchedByOptions(provider, model, options);
      if (optionCatalogModel === undefined) yield* requireAdvertisedModel(provider, model);
      const validated = yield* validateModelOptions(provider, model, options, optionCatalogModel);
      const { options: _options, ...rest } = selection;
      return { ...rest, model, ...(validated === undefined ? {} : { options: validated }) };
    });
    const checked = validate(yield* registry.getProviders);
    return yield* cwd === undefined
      ? checked
      : checked.pipe(
          Effect.catchIf(
            (error) => error.code === "model_unavailable",
            () =>
              ProjectService.ProjectService.pipe(
                Effect.flatMap((projects) => projects.workspaceScanDirectory(cwd)),
                Effect.flatMap((scanCwd) =>
                  registry.refreshWorkspaceSnapshot({ instanceId, cwd, scanCwd }),
                ),
                Effect.flatMap(validate),
              ),
          ),
        );
  },
);

/**
 * The model a scheduled task's runs will use, when an update enables or rebinds it: the bound
 * thread's current model, else the saved one. Pausing needs no check.
 */
export const scheduledTaskRunModel = <E, R>(input: {
  readonly enabled: boolean;
  readonly existing: Pick<ScheduledTask, "enabled" | "threadId" | "modelSelection">;
  readonly threadId: ThreadId | null;
  readonly threadShell: (
    threadId: ThreadId,
  ) => Effect.Effect<
    { readonly deletedAt: unknown; readonly modelSelection: ModelSelection } | null,
    E,
    R
  >;
}): Effect.Effect<ModelSelection | undefined, E, R> => {
  const { enabled, existing, threadId } = input;
  if (!enabled || (existing.enabled && threadId === existing.threadId)) {
    return Effect.undefined;
  }
  if (threadId === null) return Effect.succeed(existing.modelSelection);
  return Effect.map(input.threadShell(threadId), (bound) =>
    bound === null || bound.deletedAt !== null ? existing.modelSelection : bound.modelSelection,
  );
};
