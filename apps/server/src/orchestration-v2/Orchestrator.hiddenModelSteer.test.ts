// fork:block-hidden-models: promoting a queued message on a hidden model to a steer is refused.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const liveSelection = { instanceId, model: "gpt-5.1-codex" };
const hiddenSelection = { instanceId, model: "gpt-5.4" };
const adapter = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed"),
} as ProviderAdapter.ProviderAdapterV2["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "hidden-model-steer" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
      settings: {
        providerModelPreferences: { [instanceId]: { hiddenModels: [hiddenSelection.model] } },
      },
    },
  ),
);

const threadId = ThreadId.make("thread:hidden-model-steer");
const sessionId = ProviderSessionId.make("session:hidden-model-steer");
const providerThreadId = ProviderThreadId.make("provider-thread:hidden-model-steer");
const runId = RunId.make("run:hidden-model-steer");
const attemptId = RunAttemptId.make("attempt:hidden-model-steer");
const rootNodeId = NodeId.make("node:hidden-model-steer");
const turnId = ProviderTurnId.make("provider-turn:hidden-model-steer");
const now = DateTime.makeUnsafe("2026-12-16T20:00:00.000Z");

const seedLiveTurn = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId,
    projectId: ProjectId.make("project:hidden-model-steer"),
    title: "Hidden model steer",
    modelSelection: liveSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  for (const event of [
    {
      id: EventId.make("seed:session"),
      type: "provider-session.attached" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: sessionId,
        driver,
        providerInstanceId: instanceId,
        status: "ready" as const,
        cwd: "/repo",
        model: liveSelection.model,
        capabilities: CodexProviderCapabilitiesV2,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    },
    {
      id: EventId.make("seed:provider-thread"),
      type: "provider-thread.updated" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: providerThreadId,
        driver,
        providerInstanceId: instanceId,
        providerSessionId: sessionId,
        appThreadId: threadId,
        ownerNodeId: null,
        nativeThreadRef: {
          driver,
          nativeId: "native:hidden-model-steer",
          strength: "strong" as const,
        },
        nativeConversationHeadRef: null,
        status: "idle" as const,
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      },
    },
    {
      id: EventId.make("seed:run"),
      type: "run.created" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: runId,
        threadId,
        ordinal: 1,
        providerInstanceId: instanceId,
        modelSelection: liveSelection,
        providerThreadId,
        userMessageId: MessageId.make("message:live"),
        rootNodeId,
        activeAttemptId: attemptId,
        status: "running" as const,
        requestedAt: now,
        startedAt: now,
        completedAt: null,
        checkpointId: null,
        contextHandoffId: null,
      },
    },
    {
      id: EventId.make("seed:node"),
      type: "node.updated" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: rootNodeId,
        threadId,
        runId,
        parentNodeId: null,
        rootNodeId,
        kind: "root_turn" as const,
        status: "running" as const,
        countsForRun: true,
        providerThreadId,
        providerTurnId: turnId,
        nativeItemRef: null,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: now,
        completedAt: null,
      },
    },
    {
      id: EventId.make("seed:attempt"),
      type: "run-attempt.created" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: attemptId,
        runId,
        attemptOrdinal: 1,
        rootNodeId,
        providerInstanceId: instanceId,
        providerThreadId,
        providerTurnId: turnId,
        reason: "initial" as const,
        status: "running" as const,
        startedAt: now,
        completedAt: null,
      },
    },
    {
      id: EventId.make("seed:turn"),
      type: "provider-turn.updated" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: turnId,
        providerThreadId,
        nodeId: rootNodeId,
        runAttemptId: attemptId,
        nativeTurnRef: { driver, nativeId: "turn:hidden-model-steer", strength: "strong" as const },
        ordinal: 1,
        status: "running" as const,
        startedAt: now,
        completedAt: null,
      },
    },
  ]) {
    yield* projections.apply(event);
  }
});

it.effect("promoting a queued message on a hidden model to a steer is refused", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* seedLiveTurn;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("queue"),
      threadId,
      messageId: MessageId.make("message:queued"),
      text: "Then check the lights.",
      attachments: [],
      modelSelection: hiddenSelection,
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
    const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
      (run) => run.status === "queued",
    )!;
    assert.deepEqual(queued.modelSelection, hiddenSelection);

    const refused = yield* orchestrator
      .dispatch({
        type: "queued-message.promote-to-steer",
        commandId: CommandId.make("promote"),
        threadId,
        queuedRunId: queued.id,
        targetRunId: runId,
      })
      .pipe(Effect.flip);
    assert.equal(refused._tag, "OrchestratorDispatchError");
    assert.ok(refused._tag === "OrchestratorDispatchError");
    assert.equal(refused.cause, "gpt-5.4 is no longer allowed. Pick another model.");

    const { runs } = yield* orchestrator.getThreadProjection(threadId);
    assert.equal(runs.find((run) => run.id === queued.id)?.status, "queued");
    const live = runs.find((run) => run.id === runId)!;
    assert.equal(live.status, "running");
    assert.deepEqual(live.modelSelection, liveSelection);
  }).pipe(Effect.provide(layerTest)),
);
