// fork:block-hidden-models: agents cannot delegate to or schedule on a model the user hid.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  EnvironmentId,
  NodeId,
  OrchestratorMcpTarget,
  type OrchestrationV2ThreadProjection,
  type Project,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  type ScheduledTask,
  type ScheduledTaskUpsertInput,
  ScheduledTaskId,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import { liveThreadShell } from "./McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";

const codexId = ProviderInstanceId.make("codex");
const peerId = ProviderInstanceId.make("codex-peer");
const projectId = ProjectId.make("project:hidden-models");
const parentThreadId = ThreadId.make("thread:hidden-models-parent");
const boundThreadId = ThreadId.make("thread:hidden-models-bound");
const parentRunId = RunId.make("run:hidden-models-parent");

const scope: McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:hidden-models"),
  requestNamespace: "provider-session:hidden-models",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:hidden-models",
    providerInstanceId: codexId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

const provider = (
  instanceId: ProviderInstanceId,
  models: ReadonlyArray<string>,
): ServerProvider => ({
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: "test",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-12-16T00:00:00.000Z",
  models: models.map((slug) => ({ slug, name: slug, isCustom: false, capabilities: null })),
  slashCommands: [],
  skills: [],
});

const providers = [
  {
    ...provider(codexId, ["gpt-visible", "gpt-hidden"]),
    workspaceSnapshots: [
      {
        cwd: "/repo/hidden-models",
        checkedAt: "2026-12-16T00:00:00.000Z",
        slashCommands: [],
        skills: [],
        models: provider(codexId, ["gpt-visible", "gpt-workspace"]).models,
      },
    ],
  },
  provider(peerId, ["peer-a", "peer-b"]),
];

const settings = {
  providerInstances: {
    [codexId]: {
      driver: ProviderDriverKind.make("codex"),
      config: { allowedModels: ["gpt-visible"] },
    },
    [peerId]: { driver: ProviderDriverKind.make("codex"), config: { allowedModels: [] } },
  },
};

const task = (overrides: Partial<ScheduledTask>): ScheduledTask => ({
  id: ScheduledTaskId.make("scheduled-task:hidden-models"),
  title: "Nightly",
  prompt: "Check the build",
  enabled: true,
  schedule: { type: "interval", everyMs: 3_600_000 },
  projectId,
  threadId: null,
  sendMode: "queue",
  workspaceStrategy: { type: "root" },
  modelSelection: { instanceId: codexId, model: "gpt-visible" },
  runtimeMode: "approval-required",
  interactionMode: "default",
  createdBy: "agent",
  creationSource: "mcp",
  createdAt: "2026-12-16T00:00:00.000Z",
  updatedAt: "2026-12-16T00:00:00.000Z",
  nextRunAt: null,
  lastRunAt: null,
  lastRunStatus: "never",
  lastRunError: null,
  runCount: 0,
  ...overrides,
});

const harness = (parentModel: string, tasks: ReadonlyArray<ScheduledTask> = []) => {
  const calls = { refreshes: 0, dispatched: 0, upserted: 0 };
  const modelSelection = { instanceId: codexId, model: parentModel };
  const parent = {
    thread: {
      id: parentThreadId,
      projectId,
      title: "Parent",
      createdBy: "user",
      creationSource: "web",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      archivedAt: null,
    },
    runs: [
      {
        id: parentRunId,
        ordinal: 1,
        status: "running",
        rootNodeId: NodeId.make("node:hidden-models-root"),
        providerInstanceId: codexId,
        modelSelection,
      },
    ],
    contextTransfers: [],
    subagents: [],
  } as unknown as OrchestrationV2ThreadProjection;
  const dependencies = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    ServerSettings.layerTest(settings),
    Layer.succeed(ThreadManagementService.ThreadManagementService, {
      hasReceipt: () => Effect.succeed(false),
      assertProviderInstanceEnabled: () => Effect.void,
      getThreadRecords: () => Effect.succeed(parent),
      getThreadShell: (threadId: ThreadId) =>
        Effect.succeed(
          threadId === parentThreadId
            ? { ...liveThreadShell(parentThreadId), projectId, modelSelection }
            : liveThreadShell(threadId),
        ),
      dispatch: () =>
        Effect.sync(() => {
          calls.dispatched += 1;
          return { sequence: 1, storedEvents: [] };
        }),
    } as unknown as ThreadManagementService.ThreadManagementService["Service"]),
    Layer.succeed(ProviderRegistry.ProviderRegistry, {
      getProviders: Effect.succeed(providers),
      refreshInstance: () =>
        Effect.sync(() => {
          calls.refreshes += 1;
          return providers;
        }),
      refreshWorkspaceSnapshot: () =>
        Effect.sync(() => {
          calls.refreshes += 1;
          return providers;
        }),
    } as unknown as ProviderRegistry.ProviderRegistry["Service"]),
    Layer.succeed(ProviderAdapterRegistry.ProviderAdapterRegistryV2, {
      list: () => Effect.succeed([codexId, peerId]),
    } as unknown as ProviderAdapterRegistry.ProviderAdapterRegistryV2["Service"]),
    Layer.succeed(ProjectService.ProjectService, {
      getById: (id: ProjectId) =>
        Effect.succeedSome({ id, workspaceRoot: "/repo/hidden-models" } as Project),
      workspaceScanDirectory: (cwd: string) => Effect.succeed(cwd),
    } as unknown as ProjectService.ProjectService["Service"]),
    Layer.succeed(ScheduledTaskService.ScheduledTaskService, {
      list: () => Effect.succeed({ tasks }),
      upsert: (input: ScheduledTaskUpsertInput) =>
        Effect.sync(() => {
          calls.upserted += 1;
          return {
            task: { ...task(tasks[0] ?? {}), enabled: input.enabled, threadId: input.threadId },
          };
        }),
    } as unknown as ScheduledTaskService.ScheduledTaskService["Service"]),
    Layer.succeed(
      SecretRequests.SecretRequests,
      {} as unknown as SecretRequests.SecretRequests["Service"],
    ),
    Layer.succeed(
      RemoteDelegation.RemoteDelegation,
      {} as unknown as RemoteDelegation.RemoteDelegation["Service"],
    ),
  );
  const layer = OrchestratorMcpService.layer.pipe(
    Layer.provide(
      Layer.succeed(
        ThreadLaunchService.ThreadLaunchService,
        {} as unknown as ThreadLaunchService.ThreadLaunchService["Service"],
      ),
    ),
    Layer.provide(
      Layer.succeed(GitVcsDriver.GitVcsDriver, {
        resolvePrimaryRemoteName: () => Effect.succeed("origin"),
        resolveDefaultBranchName: () => Effect.succeed("main"),
        resolveCommit: () => Effect.succeed({ commitSha: "abc123" }),
      } as unknown as GitVcsDriver.GitVcsDriver["Service"]),
    ),
    Layer.provide(dependencies),
  );
  return { calls, mcp: OrchestratorMcpService.OrchestratorMcpService.pipe(Effect.provide(layer)) };
};

const decodeTarget = Schema.decodeUnknownEffect(OrchestratorMcpTarget);

it.effect(
  "capabilities omit unlisted workspace and inherited rows without changing the selection",
  () =>
    Effect.gen(function* () {
      const { mcp } = harness("gpt-workspace");
      const result = yield* (yield* mcp).capabilities(scope);
      assert.equal(result.inheritedModel, "gpt-workspace");
      assert.deepEqual(
        result.providers
          .find((entry) => entry.providerInstanceId === codexId)
          ?.models.map((model) => model.id),
        ["gpt-visible"],
      );
    }),
);

describe("delegate_task refuses hidden models", () => {
  it.effect.each([
    { name: "an explicit hidden model the provider lists", model: "gpt-hidden" },
    { name: "an explicit hidden model the provider does not list", model: "gpt-ghost" },
  ])("$name, without refreshing the provider", ({ model }) =>
    Effect.gen(function* () {
      const { calls, mcp } = harness("gpt-visible");
      const error = yield* (yield* mcp)
        .delegateTask(scope, {
          task: "Review the change.",
          target: yield* decodeTarget({ model }),
          mode: "async",
          clientRequestId: model,
        })
        .pipe(Effect.flip);
      assert.equal(error.code, "capability_denied");
      assert.equal(
        error.message,
        `Model ${model} is not allowed on codex. Allowed models: gpt-visible.`,
      );
      assert.deepEqual(calls, { refreshes: 0, dispatched: 0, upserted: 0 });
    }),
  );

  it.effect.each([
    {
      name: "a parent on a hidden model inheriting it",
      parentModel: "gpt-hidden",
      target: undefined,
      message: "Model gpt-hidden is not allowed on codex. Allowed models: gpt-visible.",
    },
    {
      name: "another instance whose every model is hidden",
      parentModel: "gpt-visible",
      target: { providerInstanceId: peerId },
      message: "Model peer-a is not allowed on codex-peer. Allowed models: none.",
    },
  ])("$name", ({ parentModel, target, message }) =>
    Effect.gen(function* () {
      const { calls, mcp } = harness(parentModel);
      const error = yield* (yield* mcp)
        .delegateTask(scope, {
          task: "Review the change.",
          ...(target === undefined ? {} : { target: yield* decodeTarget(target) }),
          mode: "async",
          clientRequestId: parentModel,
        })
        .pipe(Effect.flip);
      assert.equal(error.code, "capability_denied");
      assert.equal(error.message, message);
      assert.equal(calls.dispatched, 0);
    }),
  );
});

describe("scheduled tasks refuse hidden models", () => {
  it.effect("schedule_task from a chat on a hidden model", () =>
    Effect.gen(function* () {
      const { calls, mcp } = harness("gpt-hidden");
      const error = yield* (yield* mcp)
        .scheduleTask(scope, {
          prompt: "Check the build",
          schedule: { type: "interval", everyMs: 3_600_000 },
        })
        .pipe(Effect.flip);
      assert.equal(error.code, "capability_denied");
      assert.equal(calls.upserted, 0);
    }),
  );

  it.effect.each([
    {
      name: "binding to a chat on a hidden model",
      parentModel: "gpt-hidden",
      existing: task({}),
      bindToCurrentThread: true,
    },
    {
      name: "unbinding a task saved on a hidden model",
      parentModel: "gpt-visible",
      existing: task({
        threadId: boundThreadId,
        modelSelection: { instanceId: codexId, model: "gpt-hidden" },
      }),
      bindToCurrentThread: false,
    },
  ])(
    "update_scheduled_task refuses $name, but may pause it",
    ({ parentModel, existing, bindToCurrentThread }) =>
      Effect.gen(function* () {
        const { calls, mcp } = harness(parentModel, [existing]);
        const service = yield* mcp;
        const error = yield* service
          .updateScheduledTask(scope, { scheduledTaskId: existing.id, bindToCurrentThread })
          .pipe(Effect.flip);
        assert.equal(error.code, "capability_denied");
        assert.equal(calls.upserted, 0);
        const paused = yield* service.updateScheduledTask(scope, {
          scheduledTaskId: existing.id,
          bindToCurrentThread,
          enabled: false,
        });
        assert.equal(paused.enabled, false);
        assert.equal(calls.upserted, 1);
      }),
  );
});
