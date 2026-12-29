// fork:codex-allowed-models
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { CodexSettings } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import * as CodexAdapter from "../orchestration-v2/Adapters/CodexAdapter.ts";
import { makeFakeCodexClient } from "../orchestration-v2/Adapters/CodexFakeClient.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import * as ServerSettings from "../serverSettings.ts";
import { codexModelRefusal } from "./forkCodexAllowedModels.ts";

const codexSettings = Schema.decodeSync(CodexSettings)({});
const instanceId = ProviderInstanceId.make("codex_mk");
const settingsWith = (config: unknown) => ({
  providerInstances: { [instanceId]: { driver: ProviderDriverKind.make("codex"), config } },
});
const allowList = settingsWith({ allowedModels: ["gpt-6.3-astra"] });
const lockedPolicy = { lockedSettings: [`providerInstances.${instanceId}`] };
const pick = (model: string) => ({ instanceId, model });

it("allows a model on the locked instance's list", () => {
  expect(codexModelRefusal(allowList, lockedPolicy, pick("gpt-6.3-astra"))).toBeUndefined();
});

it("refuses a model not on the locked instance's list", () => {
  const refusal = codexModelRefusal(allowList, lockedPolicy, pick("gpt-6.2-sol"));
  expect(refusal?.title).toBe("Model not allowed");
  expect(refusal).toHaveProperty("class", "validation_error");
  expect(refusal?.message).toBe(
    "gpt-6.2-sol is not allowed. Pick another model. Allowed: gpt-6.3-astra.",
  );
});

it("refuses every model when the locked instance has no list", () => {
  const refusal = codexModelRefusal(settingsWith({}), lockedPolicy, pick("gpt-6.3-astra"));
  expect(refusal?.signal).toBe("codex-allowed-models-missing");
  expect(refusal).not.toHaveProperty("class");
});

it("refuses an instance the policy does not lock, even with its own list", () => {
  const otherPolicy = { lockedSettings: ["providerInstances.other"] };
  const refusal = codexModelRefusal(allowList, otherPolicy, pick("gpt-6.3-astra"));
  expect(refusal?.signal).toBe("codex-allowed-models-unlocked");
  expect(refusal).not.toHaveProperty("class");
});

it.live("a refused message does not hold back the allowed message queued behind it", () =>
  Effect.gen(function* () {
    const release = yield* Deferred.make<void>();
    const fake = yield* makeFakeCodexClient({
      onTurnStart: ({ threadId, turnId, controller }) =>
        Deferred.await(release).pipe(
          Effect.andThen(controller.emitTextTurn({ threadId, turnId, text: "done" })),
        ),
    });
    const registry = ProviderAdapterRegistry.layerFromAdaptersEffect(
      CodexAdapter.createCodexAdapter({
        instanceId,
        displayName: undefined,
        environment: [],
        enabled: true,
        config: codexSettings,
      }).pipe(Effect.map((adapter) => [adapter])),
    ).pipe(
      Layer.provide(
        Layer.mergeAll(
          fake.factoryLayer,
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-codex-allowed-models-" }),
          ServerSettings.layerTest().pipe(Layer.orDie),
          IdAllocator.layer,
          PortScanner.layerTest,
        ).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
      ),
    );
    const layer = ProviderReplayHarness.layerWithRegistry(
      { name: "codex-allowed-models" },
      registry,
      {
        settings: allowList,
        managedPolicy: {
          schemaVersion: 1,
          organization: "Test",
          settings: {
            [`providerInstances.${instanceId}`]: {
              value: allowList.providerInstances[instanceId],
              locked: true,
            },
          },
        },
      },
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make("thread:codex-allowed-models");
      const { sequence } = yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create"),
        threadId,
        projectId: ProjectId.make("project:codex-allowed-models"),
        title: "Queue",
        modelSelection: pick("gpt-6.3-astra"),
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const send = (id: string, model: string, type: "start_immediately" | "queue_after_active") =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(id),
          text: id,
          attachments: [],
          modelSelection: pick(model),
          dispatchMode: { type },
          createdBy: "user",
          creationSource: "web",
        });
      yield* send("live", "gpt-6.3-astra", "start_immediately");
      yield* send("refused", "gpt-6-luna", "queue_after_active");
      yield* send("allowed", "gpt-6.3-astra", "queue_after_active");
      yield* Deferred.succeed(release, undefined);
      const runs = yield* orchestrator
        .streamStoredEventsFrom({ threadId, afterSequence: sequence })
        .pipe(
          Stream.mapEffect(() => orchestrator.getThreadProjection(threadId)),
          Stream.map((projection) => projection.runs),
          Stream.filter((all) => all.length === 3 && all.every((run) => run.completedAt !== null)),
          Stream.runHead,
          Effect.flatMap(Effect.fromOption),
          Effect.timeout("30 seconds"),
        );
      expect(Object.fromEntries(runs.map((run) => [run.userMessageId, run.status]))).toEqual({
        live: "completed",
        refused: "failed",
        allowed: "completed",
      });
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.scoped),
);
