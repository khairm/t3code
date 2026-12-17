// fork:block-hidden-models: a run on a hidden model fails at start, before any provider session.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ServerSettingsError,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as TaskFolderStore from "../workspace/TaskFolderStore.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as CheckpointService from "./CheckpointService.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderTurnStartService from "./ProviderTurnStartService.ts";
import * as ProviderTurnStartServiceTestkit from "../../testkit/ProviderTurnStartFixtures.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as ThreadViewers from "./ThreadViewers.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("claudeAgent");
const hiddenSettings = {
  providerInstances: {
    [instanceId]: {
      driver: ProviderDriverKind.make("claudeAgent"),
      config: { allowedModels: ["claude-opus-5-5"] },
    },
    antigravity: {
      driver: ProviderDriverKind.make("antigravity"),
      config: { allowedModels: ["gemini-3.8-flash"] },
    },
  },
};

const layerFor = (
  settings: Layer.Layer<ServerSettings.ServerSettingsService, ServerSettingsError>,
) => {
  let sessionsOpened = 0;
  const adapter = {
    instanceId,
    driver: ProviderDriverKind.make("claudeAgent"),
    getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
    openSession: () =>
      Effect.suspend(() => {
        sessionsOpened++;
        return Effect.die("A hidden model must not open a provider session");
      }),
  } as ProviderAdapter.ProviderAdapter["Service"];
  const layerDatabase = SqlitePersistence.layerMemory;
  const layerHarness = Layer.mergeAll(
    layerDatabase,
    ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
    ProviderReplayHarness.layerWithRegistry(
      { name: "hidden-model-turn-start" },
      ProviderAdapterRegistry.layerFromAdapters([
        adapter,
        {
          ...adapter,
          instanceId: ProviderInstanceId.make("antigravity"),
          driver: ProviderDriverKind.make("antigravity"),
        },
      ]),
      { databaseLayer: layerDatabase, runEffectWorker: false },
    ),
  );
  // Production wiring of the start service's own dependencies, over the harness's stores.
  const layerRunExecution = RunExecutionService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        McpAppModelContext.layer,
        ThreadViewers.layer,
        ServerSettings.layerTest(),
        CheckpointService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              CheckpointStore.layer.pipe(
                Layer.provide(VcsDriverRegistry.layer),
                Layer.provide(VcsProcess.layer),
              ),
              WorkspaceFolders.layer.pipe(
                Layer.provide(Layer.mergeAll(ProjectStore.layer, TaskFolderStore.layer)),
              ),
            ),
          ),
        ),
        ProviderEventIngestor.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
      ),
    ),
  );
  // Fresh: the harness memoizes its own start service, built over its own settings.
  const layer = Layer.fresh(ProviderTurnStartService.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        ProviderTurnStartServiceTestkit.layer,
        ProjectStore.layer,
        ContextHandoffService.layer,
        layerRunExecution,
        settings,
      ),
    ),
    Layer.provide(
      Layer.mergeAll(IdAllocator.layer, TurnItemPositionStore.layer, GitVcsDriver.layer),
    ),
    Layer.provideMerge(layerHarness),
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-hidden-model-" })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  return { layer, sessionsOpened: () => sessionsOpened };
};

const startingRun = (model: string, selectedInstance = instanceId) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:hidden-model");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make("project:hidden-model"),
      title: "Hidden model",
      modelSelection: { instanceId: selectedInstance, model },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send"),
      threadId,
      messageId: MessageId.make("message:hidden-model"),
      text: "Fix the login test.",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
    const run = runs[0]!;
    assert.equal(run.status, "starting");
    return { threadId, runId: run.id };
  });

it.effect.each(["claude-fable-5-1", "fable-5.1", "gemini-3.8-flash-high"])(
  "a run on hidden %s fails as not allowed without a provider session",
  (model) => {
    const test = layerFor(ServerSettings.layerTest(hiddenSettings));
    return Effect.gen(function* () {
      const turnStart = yield* ProviderTurnStartService.ProviderTurnStartServiceV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const { threadId, runId } = yield* startingRun(
        model,
        model.startsWith("gemini") ? ProviderInstanceId.make("antigravity") : instanceId,
      );

      yield* turnStart.start({ threadId, runId, willRetry: true });

      const { runs, turnItems } = yield* projections.getThreadRecords(threadId, [
        "runs",
        "turnItems",
      ]);
      assert.equal(runs.find((run) => run.id === runId)?.status, "failed");
      const errors = turnItems.filter((item) => item.type === "error");
      assert.equal(errors.length, 1);
      const error = errors[0]!;
      assert.ok(error.type === "error");
      assert.equal(error.title, "Model not allowed");
      assert.equal(error.failure.class, "validation_error");
      assert.equal(error.failure.code, "model_hidden");
      assert.equal(error.failure.message, `${model} is no longer allowed. Pick another model.`);
      assert.equal(test.sessionsOpened(), 0);
    }).pipe(Effect.provide(test.layer));
  },
);

it.effect("a settings read failure that will retry fails the start and leaves the run", () => {
  const unreadable = Layer.effect(
    ServerSettings.ServerSettingsService,
    Effect.map(ServerSettings.ServerSettingsService, (service) => ({
      ...service,
      getSettings: Effect.fail(
        new ServerSettingsError({ settingsPath: "settings.json", operation: "read-secret" }),
      ),
    })),
  ).pipe(Layer.provide(ServerSettings.layerTest(hiddenSettings)));
  const test = layerFor(unreadable);
  return Effect.gen(function* () {
    const turnStart = yield* ProviderTurnStartService.ProviderTurnStartServiceV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { threadId, runId } = yield* startingRun("claude-fable-5-1");

    const failure = yield* turnStart.start({ threadId, runId, willRetry: true }).pipe(Effect.flip);
    assert.instanceOf(failure.cause, ServerSettingsError);

    const { runs, turnItems } = yield* projections.getThreadRecords(threadId, [
      "runs",
      "turnItems",
    ]);
    assert.equal(runs.find((run) => run.id === runId)?.status, "starting");
    assert.isFalse(turnItems.some((item) => item.type === "error"));
    assert.equal(test.sessionsOpened(), 0);
  }).pipe(Effect.provide(test.layer));
});
