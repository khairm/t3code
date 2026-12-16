// fork:block-hidden-models: an import refuses a hidden model only when it would create the thread.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadImportService from "./ThreadImportService.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

class ModelRefused extends Schema.TaggedError<ModelRefused>()("ModelRefused", {}) {}

const request = {
  source: {
    environmentId: EnvironmentId.make("environment:laptop"),
    threadId: ThreadId.make("thread:on-the-laptop"),
    handoffId: "handoff-1",
  },
  projectId: ProjectId.make("project:box"),
  title: "Flaky login test",
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
  runtimeMode: "full-access" as const,
  interactionMode: "default" as const,
  linkOrigin: { sessionId: "session-laptop", label: "T3 Code · Laptop" },
  messages: [
    {
      role: "user" as const,
      text: "Find why the login test flakes.",
      createdAt: "2026-10-06T10:00:00.000Z",
    },
  ],
  continuationPrompt: "Carry on from where you stopped on the laptop.",
};

const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
  instanceId: request.modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("No provider process needed"),
};

/** `lookupFails` makes every thread shell read fail, as when the database is unreadable. */
const layerFor = (lookupFails: { value: boolean }) => {
  const layerDatabase = SqlitePersistence.layerMemory;
  return ThreadImportService.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        layerDatabase,
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(layerDatabase),
        ),
        ProviderReplayHarness.layerWithRegistry(
          { name: "hidden-model-import" },
          ProviderAdapterRegistry.layerFromAdapters([adapter]),
          {
            databaseLayer: layerDatabase,
            runEffectWorker: false,
            wrapProjectionStore: (store) => ({
              ...store,
              getThreadShell: (threadId) =>
                lookupFails.value
                  ? Effect.fail(new ProjectionStore.ProjectionStoreReadError({ threadId }))
                  : store.getThreadShell(threadId),
            }),
          },
        ),
      ),
    ),
    Layer.provideMerge(NodeCrypto.layer),
  );
};

const probes = Effect.gen(function* () {
  const workspaceRuns = yield* Ref.make(0);
  const modelChecks = yield* Ref.make(0);
  const workspace = Ref.update(workspaceRuns, (n) => n + 1).pipe(
    Effect.as({ worktreePath: "/work/imported", branch: null, undo: Effect.void }),
  );
  const refuse = Ref.update(modelChecks, (n) => n + 1).pipe(
    Effect.andThen(Effect.fail(new ModelRefused())),
  );
  return { workspaceRuns, modelChecks, workspace, refuse };
});

it.effect("an import that would create the chat is refused before its workspace", () =>
  Effect.gen(function* () {
    const lookupFails = { value: false };
    yield* Effect.gen(function* () {
      const imports = yield* ThreadImportService.ThreadImportService;
      const { workspaceRuns, modelChecks, workspace, refuse } = yield* probes;

      const refused = yield* imports
        .importThread({ ...request, workspace, modelCheck: refuse })
        .pipe(Effect.flip);
      assert.equal(refused._tag, "ModelRefused");
      assert.equal(yield* Ref.get(modelChecks), 1);
      assert.equal(yield* Ref.get(workspaceRuns), 0);

      // Nothing was written: the next import still creates the chat.
      const next = yield* imports.importThread(request);
      assert.isTrue(next.created);
    }).pipe(Effect.provide(layerFor(lookupFails)));
  }),
);

it.effect("a retry after a lost reply is acknowledged without checking the model", () =>
  Effect.gen(function* () {
    const lookupFails = { value: false };
    yield* Effect.gen(function* () {
      const imports = yield* ThreadImportService.ThreadImportService;
      const { workspaceRuns, modelChecks, workspace, refuse } = yield* probes;

      const first = yield* imports.importThread(request);
      assert.isTrue(first.created);

      const retried = yield* imports.importThread({ ...request, workspace, modelCheck: refuse });
      assert.deepEqual(retried, { ...first, created: false });
      assert.equal(yield* Ref.get(modelChecks), 0);
      assert.equal(yield* Ref.get(workspaceRuns), 0);
    }).pipe(Effect.provide(layerFor(lookupFails)));
  }),
);

it.effect("a retry whose lookup fails is a lookup error, not a model refusal", () =>
  Effect.gen(function* () {
    const lookupFails = { value: false };
    yield* Effect.gen(function* () {
      const imports = yield* ThreadImportService.ThreadImportService;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const { workspaceRuns, modelChecks, workspace, refuse } = yield* probes;

      const first = yield* imports.importThread(request);
      assert.isTrue(first.created);
      const before = yield* projections.getThreadProjection(first.threadId);

      lookupFails.value = true;
      const failed = yield* imports
        .importThread({ ...request, workspace, modelCheck: refuse })
        .pipe(Effect.flip);
      assert.equal(failed._tag, "ThreadImportLookupError");
      assert.equal(yield* Ref.get(modelChecks), 0);
      assert.equal(yield* Ref.get(workspaceRuns), 0);

      lookupFails.value = false;
      const after = yield* projections.getThreadProjection(first.threadId);
      assert.deepEqual(after.messages, before.messages);
      assert.deepEqual(after.runs, before.runs);
    }).pipe(Effect.provide(layerFor(lookupFails)));
  }),
);
