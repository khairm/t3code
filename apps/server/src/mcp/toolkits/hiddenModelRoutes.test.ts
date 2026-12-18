// fork:block-hidden-models: every MCP route that picks a model refuses one hidden in the picker.
import { expect, it } from "@effect/vitest";
import {
  ANTIGRAVITY_DEFAULT_MODEL,
  EnvironmentId,
  type ModelSelection,
  type OrchestrationV2ThreadShell,
  ProjectId,
  type Project as ProjectRecord,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  type ServerProviderModel,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../../config.ts";
import * as ThreadImportService from "../../orchestration-v2/ThreadImportService.ts";
import * as ThreadLaunch from "../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as HandoffImport from "../../peer/handoff/HandoffImport.ts";
import * as PeerForwarding from "../../peer/PeerForwarding.ts";
import * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import * as Project from "../../project/ProjectService.ts";
import * as DocumentText from "../../provider/DocumentText.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as McpInvocationContext from "../McpInvocationContext.ts";
import * as McpToolAccess from "../McpToolAccess.ts";
import * as ProjectHandlers from "./project/handlers.ts";
import { ProjectToolkit } from "./project/tools.ts";
import * as ThreadHandlers from "./thread/handlers.ts";
import { ThreadToolkit } from "./thread/tools.ts";

const claude = ProviderInstanceId.make("claudeAgent");
const codexA = ProviderInstanceId.make("codex");
const codexB = ProviderInstanceId.make("codex-b");
const antigravity = ProviderInstanceId.make("antigravity");
const projectId = ProjectId.make("project:app");
const threadId = ThreadId.make("thread:target");
const workspaceRoot = "/projects/app";
const hidden: ModelSelection = { instanceId: codexA, model: "gpt-hidden" };

const effortModel = (slug: string): ServerProviderModel => ({
  slug,
  name: slug,
  isCustom: false,
  capabilities: {
    optionDescriptors: [
      {
        id: "reasoningEffort",
        label: "Reasoning",
        type: "select",
        options: [
          { id: "low", label: "Low" },
          { id: "high", label: "High" },
        ],
      },
    ],
  },
});

const provider = (
  instanceId: ProviderInstanceId,
  driver: string,
  models: ReadonlyArray<ServerProviderModel>,
  workspaceSnapshots?: ServerProvider["workspaceSnapshots"],
): ServerProvider => ({
  instanceId,
  driver: ProviderDriverKind.make(driver),
  enabled: true,
  installed: true,
  status: "ready",
  version: null,
  auth: { status: "authenticated" },
  checkedAt: "2026-01-01T00:00:00Z",
  models,
  slashCommands: [],
  skills: [],
  ...(workspaceSnapshots === undefined ? {} : { workspaceSnapshots }),
});

const folderSnapshots = (cwd: string) => [
  {
    cwd,
    checkedAt: "2026-01-01T00:00:00Z",
    slashCommands: [],
    skills: [],
    models: [effortModel("gpt-5.4"), effortModel("gpt-folder")],
  },
];

const providers = (folderCwd?: string): ReadonlyArray<ServerProvider> => [
  provider(
    codexA,
    "codex",
    [effortModel("gpt-5.4"), effortModel("gpt-hidden")],
    folderCwd === undefined ? undefined : folderSnapshots(folderCwd),
  ),
  provider(claude, "claudeAgent", [
    effortModel("claude-opus-5-5"),
    effortModel("claude-fable-5-2"),
  ]),
  provider(codexB, "codex", [effortModel("gpt-5.4")]),
  provider(antigravity, "antigravity", [
    {
      slug: "gemini-4-neon",
      name: "Gemini 4 Neon",
      isCustom: false,
      capabilities: {
        optionDescriptors: [
          {
            id: "thought_level",
            role: "reasoning",
            label: "Thinking",
            type: "select",
            options: [
              { id: "medium", label: "Medium" },
              { id: "high", label: "High" },
            ],
          },
        ],
      },
    },
  ]),
];

const refusedAsHidden = {
  code: "capability_denied",
  message: expect.stringContaining(`Model ${hidden.model} is not allowed on ${codexA}`),
};

const hiddenSettings = {
  providerInstances: {
    [codexA]: {
      driver: ProviderDriverKind.make("codex"),
      config: { allowedModels: ["gpt-5.4", "gpt-folder", "gpt-unknown"] },
    },
    [codexB]: { driver: ProviderDriverKind.make("codex"), config: { allowedModels: ["gpt-5.4"] } },
    [claude]: {
      driver: ProviderDriverKind.make("claudeAgent"),
      config: { allowedModels: ["claude-opus-5-5"] },
    },
    [antigravity]: {
      driver: ProviderDriverKind.make("antigravity"),
      config: { allowedModels: ["gemini-4-neon"] },
    },
  },
};

const shell = (
  id: ThreadId,
  modelSelection: ModelSelection,
  worktreePath: string | null = null,
): OrchestrationV2ThreadShell =>
  ({
    id,
    projectId,
    providerInstanceId: modelSelection.instanceId,
    modelSelection,
    worktreePath,
    runtimeMode: "full-access",
    interactionMode: "default",
    archivedAt: null,
    deletedAt: null,
  }) as unknown as OrchestrationV2ThreadShell;

const stub = <I, S>(service: Context.Key<I, S>, implementation: Partial<S>) =>
  Layer.succeed(service, implementation as S);

const harness = (input: {
  readonly catalog?: ReadonlyArray<ServerProvider>;
  readonly threads?: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly callerThreadId?: ThreadId;
  readonly folderCwd?: string;
  readonly linked?: true;
  readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
}) => {
  const dispatched: Array<{ readonly type: string; readonly modelSelection?: unknown }> = [];
  const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
  const updated: Array<unknown> = [];
  const imported: Array<unknown> = [];
  const threads = input.threads ?? [];
  const find = (id: ThreadId) => threads.find((thread) => thread.id === id) ?? null;
  const caller = input.callerThreadId === undefined ? undefined : find(input.callerThreadId);
  const catalog = Effect.succeed(input.catalog ?? providers(input.folderCwd));
  const dependencies = Layer.mergeAll(
    stub(ProviderRegistry.ProviderRegistry, {
      getProviders: catalog,
      refreshWorkspaceSnapshot: () => catalog,
    }),
    ServerSettings.layerTest(input.settings ?? hiddenSettings),
    Layer.succeed(McpInvocationContext.McpInvocationContext, {
      environmentId: EnvironmentId.make("environment"),
      requestNamespace: "client:session-1",
      thread:
        caller === undefined || caller === null
          ? undefined
          : {
              threadId: caller.id,
              providerSessionId: "provider-session-caller",
              providerInstanceId: caller.modelSelection.instanceId,
            },
      client:
        caller === undefined
          ? {
              sessionId: "session-1",
              label: "Claude Code",
              access: "full-access",
              ...(input.linked ? { linked: true } : {}),
            }
          : undefined,
      issuedAt: 0,
      capabilities: new Set(["orchestration" as const]),
    }),
    stub(ThreadManagement.ThreadManagementService, {
      getThreadShell: (id) => Effect.succeed(find(id)),
      getProjectThreadRecords: ({ threadId: id }) => Effect.succeed({ thread: find(id) } as never),
      dispatch: (command) =>
        Effect.sync(() => {
          dispatched.push(command as (typeof dispatched)[number]);
          return { sequence: 1 } as never;
        }),
    }),
    stub(ThreadLaunch.ThreadLaunchService, {
      checkWorktreeBase: () => Effect.void,
      launch: (launch) =>
        Effect.sync(() => {
          launched.push(launch);
          return {
            projection: { thread: { ...launch, id: launch.threadId ?? threadId }, runs: [] },
          } as never;
        }),
    }),
    stub(ThreadImportService.ThreadImportService, {
      importThread: (request) =>
        Effect.gen(function* () {
          if (request.modelCheck !== undefined) yield* request.modelCheck;
          imported.push(request);
          return {
            threadId: ThreadId.make("thread:imported"),
            projectId,
            created: true,
            runId: null,
          };
        }),
    }),
    stub(HandoffImport.HandoffImport, {}),
    stub(Project.ProjectService, {
      getById: (id) =>
        Effect.succeed(
          id === projectId
            ? Option.some({
                id,
                workspaceRoot,
                defaultModelSelection: null,
              } as unknown as ProjectRecord)
            : Option.none(),
        ),
      workspaceScanDirectory: Effect.succeed,
      update: (request) =>
        Effect.sync(() => {
          updated.push(request);
          return {} as never;
        }),
    }),
    stub(PeerForwarding.PeerForwarding, {}),
    stub(ManagedProjectFolders.ManagedProjectFolders, {
      namedProjectsRoot: "/projects",
      isScratchProject: () => Effect.succeed(false),
    }),
    // Reached by other tools in the toolkits, never by these routes.
    stub(DocumentText.DocumentText, {}),
    stub(GitVcsDriver.GitVcsDriver, {}),
    stub(ServerConfig.ServerConfig, {}),
  ).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));
  const threadTool = Effect.fn("test.threadTool")(function* (
    name: "t3_thread_configure" | "t3_thread_transfer",
    params: unknown,
  ) {
    const toolkit = yield* ThreadToolkit.pipe(
      Effect.provide(
        McpToolAccess.HandlersLayer.layer(ThreadHandlers.layer).pipe(Layer.provide(dependencies)),
      ),
    );
    const result = yield* toolkit
      .handle(name, params as never)
      .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies));
    return result.at(-1)?.result;
  });
  const projectTool = Effect.fn("test.projectTool")(function* (
    name: "t3_thread_launch" | "t3_thread_import" | "t3_project_update",
    params: unknown,
  ) {
    const toolkit = yield* ProjectToolkit.pipe(
      Effect.provide(
        McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(Layer.provide(dependencies)),
      ),
    );
    const result = yield* toolkit
      .handle(name, params as never)
      .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies));
    return result.at(-1)?.result;
  });
  return { threadTool, projectTool, dispatched, launched, updated, imported };
};

const configure = (
  modelSelection: ModelSelection,
  options: {
    readonly thread?: OrchestrationV2ThreadShell;
    readonly folderCwd?: string;
    readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
  } = {},
) =>
  Effect.gen(function* () {
    const thread = options.thread ?? shell(threadId, { instanceId: codexA, model: "gpt-5.4" });
    const run = harness({
      threads: [thread],
      ...(options.folderCwd === undefined ? {} : { folderCwd: options.folderCwd }),
      ...(options.settings === undefined ? {} : { settings: options.settings }),
    });
    const result = yield* run.threadTool("t3_thread_configure", {
      threadId: thread.id,
      modelSelection,
    });
    return { result, dispatched: run.dispatched };
  });

it.effect("t3_thread_configure refuses hidden and unlisted models and keeps valid picks", () =>
  Effect.gen(function* () {
    const refusedHidden = yield* configure(hidden);
    expect(refusedHidden.result).toMatchObject(refusedAsHidden);
    expect(refusedHidden.dispatched).toEqual([]);

    const unlisted = yield* configure({ instanceId: codexA, model: "gpt-unknown" });
    expect(unlisted.result).toMatchObject({ code: "model_unavailable" });
    expect(unlisted.dispatched).toEqual([]);

    const hiddenSuffixed = yield* configure({
      instanceId: antigravity,
      model: "gemini-3.8-flash-high",
    });
    expect(hiddenSuffixed.result).toMatchObject({ code: "capability_denied" });
    expect(hiddenSuffixed.dispatched).toEqual([]);

    // A custom legacy name does not unhide its hidden family.
    const customLegacy = yield* configure(
      { instanceId: antigravity, model: "gemini-4-neon-high" },
      {
        settings: {
          providerInstances: {
            [antigravity]: {
              driver: ProviderDriverKind.make("antigravity"),
              config: { allowedModels: [], customModels: ["gemini-4-neon-high"] },
            },
          },
        },
      },
    );
    expect(customLegacy.result).toMatchObject({ code: "capability_denied" });
    expect(customLegacy.dispatched).toEqual([]);

    const suffixed = yield* configure({ instanceId: antigravity, model: "gemini-4-neon-high" });
    expect(suffixed.dispatched.map((command) => command.modelSelection)).toEqual([
      {
        instanceId: antigravity,
        model: "gemini-4-neon",
        options: [{ id: "thought_level", value: "high" }],
      },
    ]);

    // The thread's worktree, else its project folder, can list models the machine does not.
    const folderModel = { instanceId: codexA, model: "gpt-folder" };
    for (const [worktreePath, folderCwd] of [
      ["/worktrees/feature", "/worktrees/feature"],
      [null, workspaceRoot],
    ] as const) {
      const listedThere = yield* configure(folderModel, {
        thread: shell(threadId, { instanceId: codexA, model: "gpt-5.4" }, worktreePath),
        folderCwd,
      });
      expect(listedThere.dispatched.map((command) => command.modelSelection)).toEqual([
        folderModel,
      ]);
    }

    // A pilot hop carries the chat's options to the same model on another instance.
    const options = [{ id: "reasoningEffort", value: "high" }];
    const hop = yield* configure(
      { instanceId: codexB, model: "gpt-5.4", options },
      { thread: shell(threadId, { instanceId: codexA, model: "gpt-5.4", options }) },
    );
    expect(hop.dispatched).toEqual([
      expect.objectContaining({
        type: "provider.switch",
        modelSelection: { instanceId: codexB, model: "gpt-5.4", options },
      }),
    ]);
  }),
);

it.effect(
  "a model-less Antigravity launch checks the advertised default or leaves it to the fleet filter",
  () =>
    Effect.gen(function* () {
      const modelSelection = { instanceId: antigravity, model: ANTIGRAVITY_DEFAULT_MODEL };
      const launch = Effect.fnUntraced(function* (
        config: { allowedModels: string[]; binaryPath?: string },
        slug?: string,
      ) {
        const models = slug ? [{ ...effortModel(slug), aliases: [ANTIGRAVITY_DEFAULT_MODEL] }] : [];
        const run = harness({
          catalog: [provider(antigravity, "antigravity", models)],
          settings: {
            providerInstances: {
              [antigravity]: { driver: ProviderDriverKind.make("antigravity"), config },
            },
          },
        });
        const result = yield* run.projectTool("t3_thread_launch", {
          projectId,
          title: "Worker",
          modelSelection,
        });
        return { result, launched: run.launched };
      });
      const allowedModels = ["gemini-4-neon"];
      const filtered = { allowedModels, binaryPath: "/run/t3-antigravity/agy" };
      const windows =
        "C:\\Users\\khair\\AppData\\Local\\t3-server\\antigravity-filter\\current\\agy.exe";
      for (const binaryPath of [filtered.binaryPath, windows]) {
        expect((yield* launch({ allowedModels, binaryPath })).launched).toMatchObject([
          { modelSelection },
        ]);
      }
      expect((yield* launch(filtered, "gemini-4-neon")).launched).toMatchObject([
        { modelSelection },
      ]);
      for (const denied of [
        yield* launch(filtered, "gemini-3.8-flash"),
        yield* launch({ allowedModels }),
        yield* launch({ ...filtered, binaryPath: windows.slice(3) }),
        yield* launch({ ...filtered, allowedModels: [] }),
      ]) {
        expect(denied.result).toMatchObject({ code: "capability_denied" });
        expect(denied.launched).toEqual([]);
      }
    }),
);

it.effect("configure and launch validate options on the Claude base and retain [1m]", () =>
  Effect.gen(function* () {
    const modelSelection = {
      instanceId: claude,
      model: "claude-opus-5-5[1m]",
      options: [{ id: "reasoningEffort", value: "high" }],
    };
    const configured = yield* configure(modelSelection);
    expect(configured.dispatched).toMatchObject([{ modelSelection }]);
    const launch = harness({});
    yield* launch.projectTool("t3_thread_launch", { projectId, title: "Worker", modelSelection });
    expect(launch.launched).toMatchObject([{ modelSelection }]);
    const denied = yield* configure({ instanceId: claude, model: "claude-fable-5-2[1m]" });
    expect(denied.result).toMatchObject({ code: "capability_denied" });
    expect(denied.dispatched).toEqual([]);
  }),
);

it.effect("a launch inheriting, a fork of, or an import of a hidden model starts nothing", () =>
  Effect.gen(function* () {
    const callerId = ThreadId.make("thread:caller");
    const launch = harness({ threads: [shell(callerId, hidden)], callerThreadId: callerId });
    expect(
      yield* launch.projectTool("t3_thread_launch", { projectId, title: "Worker" }),
    ).toMatchObject(refusedAsHidden);
    expect(launch.launched).toEqual([]);

    const fork = harness({ threads: [shell(threadId, hidden)] });
    expect(
      yield* fork.threadTool("t3_thread_transfer", { action: "fork", threadId }),
    ).toMatchObject(refusedAsHidden);
    expect(fork.dispatched).toEqual([]);

    const imports = harness({ linked: true });
    expect(
      yield* imports.projectTool("t3_thread_import", {
        source: {
          environmentId: EnvironmentId.make("elsewhere"),
          threadId: ThreadId.make("thread-there"),
          handoffId: "handoff-1",
        },
        projectId,
        title: "Moved",
        modelSelection: hidden,
        messages: [],
      }),
    ).toMatchObject(refusedAsHidden);
    expect(imports.imported).toEqual([]);
  }),
);

it.effect("t3_project_update refuses a hidden default model", () =>
  Effect.gen(function* () {
    const run = harness({});
    expect(
      yield* run.projectTool("t3_project_update", {
        projectId,
        defaultModelSelection: hidden,
      }),
    ).toMatchObject(refusedAsHidden);
    expect(run.updated).toEqual([]);
  }),
);
