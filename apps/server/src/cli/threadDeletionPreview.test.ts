// fork:thread-deletion-preview
// oxlint-disable effecttsgo/node-builtin-import -- drives the real CLI as a child process and holds a raw writer.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeReadline from "node:readline";
import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import packageJson from "../../package.json" with { type: "json" };
import {
  makeMessage,
  makeThread,
  messageUpdatedEvent,
  TEST_MODEL_SELECTION,
  TEST_PROVIDER_DRIVER,
  TEST_PROVIDER_INSTANCE_ID,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { BUILD_MIGRATION_HEAD } from "../persistence/Migrations.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";

const serverDir = NodePath.resolve(import.meta.dirname, "../..");
const instanceId = TEST_PROVIDER_INSTANCE_ID;
const adapter = {
  instanceId,
  driver: TEST_PROVIDER_DRIVER,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed"),
} as ProviderAdapter.ProviderAdapter["Service"];

const tempDir = (prefix: string) =>
  Effect.flatMap(FileSystem.FileSystem, (fs) => fs.makeTempDirectoryScoped({ prefix }));
const listing = (dir: string) =>
  NodeFS.readdirSync(dir, { recursive: true, encoding: "utf8" }).toSorted();
const hash = (file: string) =>
  NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(file)).digest("hex");
const dbPathOf = (home: string) => NodePath.join(home, "userdata", "statev2.sqlite");

const spawnPreview = (args: ReadonlyArray<string>, env: NodeJS.ProcessEnv = process.env) =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const child = NodeChildProcess.spawn(
        process.execPath,
        ["src/bin.ts", "thread", "deletion-preview", ...args],
        { cwd: serverDir, env, stdio: ["pipe", "pipe", "pipe"] },
      );
      let stderr = "";
      child.stderr.on("data", (chunk) => (stderr += chunk));
      const exited = new Promise<number | null>((resolve) => child.on("exit", resolve));
      const lines = NodeReadline.createInterface({ input: child.stdout })[Symbol.asyncIterator]();
      return {
        ask: (request: object) =>
          Effect.promise(async () => {
            child.stdin.write(`${JSON.stringify(request)}\n`);
            const next = await lines.next();
            assert.isFalse(next.done, stderr);
            return JSON.parse(next.value) as Record<string, any>;
          }),
        finish: (input = "") =>
          Effect.promise(async () => {
            child.stdin.end(input);
            const rest: Array<string> = [];
            for (let next = await lines.next(); !next.done; next = await lines.next()) {
              rest.push(next.value);
            }
            return { code: await exited, stdout: rest, stderr };
          }),
      };
    }),
    (preview) => preview.finish().pipe(Effect.asVoid),
  );

const harness = (dbPath: string) => {
  const database = SqlitePersistence.layerFromPath(dbPath).pipe(Layer.provide(NodeServices.layer));
  return Layer.merge(
    database,
    ProviderReplayHarness.layerWithRegistry(
      { name: "thread-deletion-preview" },
      ProviderAdapterRegistry.layerFromAdapters([adapter]),
      { databaseLayer: database, runEffectWorker: false },
    ),
  );
};

const created = (thread: OrchestrationV2AppThread) =>
  threadCreatedEvent(`event:preview:${thread.id}:created`, thread);
const deleted = (thread: OrchestrationV2AppThread, at: DateTime.Utc) => ({
  id: EventId.make(`event:preview:${thread.id}:deleted`),
  type: "thread.deleted" as const,
  threadId: thread.id,
  providerInstanceId: instanceId,
  occurredAt: at,
  payload: { ...thread, deletedAt: at, updatedAt: at },
});
const withContent = (thread: OrchestrationV2AppThread) => [
  created(thread),
  messageUpdatedEvent(
    `event:preview:${thread.id}:message`,
    makeMessage(thread.id, MessageId.make(`message:${thread.id}`), thread.createdAt),
  ),
];

it.live("answers what T3's own delete and purge then do, beside a live server", () =>
  Effect.gen(function* () {
    const home = yield* tempDir("t3-deletion-preview-");
    const dbPath = dbPathOf(home);
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const id = (name: string) => ThreadId.make(`thread:preview:${name}`);
      const thread = (name: string, overrides: Partial<OrchestrationV2AppThread> = {}) =>
        makeThread(id(name), now, { title: `Title ${name}`, ...overrides });
      const runFork = (name: string, source: string) =>
        thread(name, {
          forkedFrom: { type: "run", threadId: id(source), runId: RunId.make("run") },
        });
      const transfer = (
        type: "fork" | "merge_back",
        threadId: ThreadId,
        sourceThreadId: ThreadId,
        targetThreadId: ThreadId,
        status: "pending" | "consumed",
      ) => ({
        id: EventId.make(`event:preview:${type}:${targetThreadId}`),
        type: "context-transfer.created" as const,
        threadId,
        occurredAt: now,
        payload: {
          id: ContextTransferId.make(`transfer:preview:${type}:${targetThreadId}`),
          type,
          sourceThreadId,
          targetThreadId,
          sourcePoint: { threadId: sourceThreadId },
          basePoint: null,
          sourceProviderInstanceId: instanceId,
          targetProviderInstanceId: instanceId,
          targetRunId: null,
          status,
          resolution: null,
          createdBy: "user" as const,
          error: null,
          createdAt: now,
          updatedAt: now,
          consumedAt: status === "pending" ? null : now,
        },
      });

      // Cascade: side chat and nested helpers go with the parent; a plain fork stays.
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("preview-create"),
        createdBy: "user",
        creationSource: "web",
        threadId: id("parent"),
        projectId: ProjectId.make("project:preview"),
        title: "Parent",
        modelSelection: TEST_MODEL_SELECTION,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
      });
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("preview-fork-side"),
        createdBy: "user",
        creationSource: "web",
        sourceThreadId: id("parent"),
        targetThreadId: id("side"),
        sourcePoint: { type: "latest_stable" },
        sideChat: true,
      });
      yield* sink.write({
        events: [
          created(runFork("fork", "parent")),
          transfer("fork", id("parent"), id("parent"), id("fork"), "consumed"),
        ],
      });
      const parent = (yield* orchestrator.getThreadProjection(id("parent"))).thread;
      const helper = (name: string, parentName: string) =>
        created({
          ...parent,
          id: id(name),
          creationSource: "provider",
          lineage: {
            parentThreadId: id(parentName),
            rootThreadId: id("parent"),
            relationshipToParent: "subagent",
          },
        });
      yield* sink.write({ events: [helper("helper", "parent"), helper("nested", "helper")] });

      const live = yield* spawnPreview(["--base-dir", home]);
      const proto = ThreadId.make("__proto__");
      const before = yield* live.ask({
        cascade: [id("parent"), id("fork"), id("missing"), proto],
      });
      assert.equal(before.version, packageJson.version);
      assert.sameMembers(before.cascade[id("parent")], [id("side"), id("helper"), id("nested")]);
      assert.deepEqual(before.cascade[id("fork")], []);
      assert.isNull(before.cascade[id("missing")]);
      assert.isTrue(Object.hasOwn(before.cascade, proto));

      yield* orchestrator.dispatch({
        type: "thread.delete",
        commandId: CommandId.make("preview-delete"),
        threadId: id("parent"),
      });
      const family = ["parent", "side", "fork", "helper", "nested"].map(id);
      const deletedNow: Array<ThreadId> = [];
      for (const threadId of family) {
        if (((yield* projections.findThread(threadId))?.deletedAt ?? null) !== null) {
          deletedNow.push(threadId);
        }
      }
      assert.sameMembers(deletedNow, [id("parent"), ...before.cascade[id("parent")]]);

      // Purge: content T3 holds back for a live reader, and content it frees.
      const later = DateTime.add(now, { hours: 1 });
      const live2 = thread("reader");
      const openTaskParent = thread("task-parent");
      const openTaskChild = thread("task-child", {
        lineage: {
          parentThreadId: openTaskParent.id,
          rootThreadId: openTaskParent.id,
          relationshipToParent: "subagent",
        },
      });
      const threads = {
        plain: thread("plain"),
        source: thread("source"),
        chainRoot: thread("chain-root"),
        chainMiddle: runFork("chain-middle", "chain-root"),
        mergeSource: thread("merge-source"),
        effect: thread("effect"),
      };
      const liveReaders = [runFork("source-fork", "source"), runFork("chain-tip", "chain-middle")];
      yield* sink.write({
        events: [
          ...Object.values(threads),
          ...liveReaders,
          live2,
          openTaskParent,
          openTaskChild,
        ].flatMap(withContent),
      });
      yield* sink.write({
        events: [
          transfer("merge_back", live2.id, threads.mergeSource.id, live2.id, "pending"),
          {
            id: EventId.make("event:preview:open-task"),
            type: "subagent.updated",
            threadId: openTaskParent.id,
            occurredAt: now,
            payload: {
              id: NodeId.make("subagent:preview"),
              threadId: openTaskParent.id,
              runId: null,
              parentNodeId: NodeId.make("node:preview"),
              origin: "provider_native",
              createdBy: "agent",
              driver: TEST_PROVIDER_DRIVER,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: openTaskChild.id,
              nativeTaskRef: null,
              prompt: "Task",
              progress: "Working",
              title: "Task",
              model: null,
              status: "running",
              result: null,
              startedAt: now,
              completedAt: null,
              updatedAt: now,
            },
          },
        ],
      });
      yield* sql`
        INSERT INTO orchestration_v2_effect_outbox (
          effect_id, command_id, thread_id, effect_type, payload_json, status,
          available_at, created_at, updated_at
        ) VALUES (
          'effect:preview', 'command:preview', ${threads.effect.id}, 'terminal.cleanup',
          '{"type":"terminal.cleanup"}', 'pending', '2026-11-01T00:00:00.000Z',
          '2026-11-01T00:00:00.000Z', '2026-11-01T00:00:00.000Z'
        )
      `;
      yield* sink.write({
        events: [...Object.values(threads), openTaskChild].map((item) =>
          deleted(item, item === threads.plain ? later : now),
        ),
      });

      const asked = [...Object.values(threads).map((item) => item.id), openTaskChild.id];
      const allAsked = [...deletedNow, ...asked, live2.id, id("missing"), proto];
      const held = asked.filter((threadId) => threadId !== threads.plain.id);
      const first = yield* live.ask({ purge: allAsked, contentTables: true, purgeTiming: true });
      assert.deepEqual(first.contentTables, ProjectionMaintenance.DELETED_THREAD_CONTENT_TABLES);
      assert.equal(first.purgeTiming.threadId, threads.plain.id);
      assert.isAtLeast(first.purgeTiming.seconds, 0);
      const answered = (state: string) =>
        allAsked.filter((threadId) => first.purge.asked[threadId] === state);
      const pending = answered("pending");
      const heldNow = answered("held");
      assert.include(pending, threads.plain.id);
      assert.includeMembers(heldNow, held);
      assert.sameMembers([...pending, ...heldNow], [...deletedNow, ...asked]);
      assert.sameMembers(first.purge.pending, pending);
      for (const threadId of [live2.id, id("missing"), proto]) {
        assert.isTrue(Object.hasOwn(first.purge.asked, threadId));
        assert.isNull(first.purge.asked[threadId]);
      }

      // T3's own sweep and its check after a delete then do exactly that.
      yield* maintenance.pruneEventStore(Effect.void);
      const title = (threadId: ThreadId) =>
        projections.findThread(threadId).pipe(Effect.map((row) => row?.title));
      for (const threadId of pending) {
        assert.equal(yield* title(threadId), ProjectionMaintenance.DELETED_THREAD_TITLE);
      }
      for (const threadId of heldNow) {
        assert.equal(yield* maintenance.purgeDeletedThread(threadId), 0);
        assert.notEqual(yield* title(threadId), ProjectionMaintenance.DELETED_THREAD_TITLE);
      }
      const request = { purge: allAsked, cascade: [live2.id] };
      const before2 = listing(home);
      const second = yield* live.ask(request);
      assert.deepEqual(second.purge.pending, []);
      for (const threadId of pending) assert.equal(second.purge.asked[threadId], "done");
      for (const threadId of heldNow) assert.equal(second.purge.asked[threadId], "held");
      assert.equal((yield* live.finish()).code, 0);
      assert.deepEqual(listing(home), before2);

      // A frozen copy answers the same, and an unwritable HOME gets nothing.
      const copies = yield* tempDir("t3-deletion-preview-copy-");
      const copy = NodePath.join(copies, "copy.sqlite");
      yield* sql.unsafe(`VACUUM INTO '${copy}'`);
      const lockedHome = NodePath.join(copies, "home");
      NodeFS.mkdirSync(lockedHome, { mode: 0o555 });
      const { XDG_CACHE_HOME: _cache, ...env } = process.env;
      const frozen = yield* spawnPreview(["--db-file", copy], { ...env, HOME: lockedHome });
      assert.deepEqual(yield* frozen.ask(request), second);
      assert.equal((yield* frozen.finish()).code, 0);
      assert.deepEqual(listing(copies), ["copy.sqlite", "home"]);
    }).pipe(Effect.provide(harness(dbPath)));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "refuses a database at another migration level, or with no server, and changes nothing",
  () =>
    Effect.gen(function* () {
      const home = yield* tempDir("t3-deletion-preview-refuse-");
      const dbPath = dbPathOf(home);
      yield* Layer.build(
        SqlitePersistence.layerFromPath(dbPath).pipe(Layer.provide(NodeServices.layer)),
      ).pipe(Effect.scoped);

      const refused = (args: ReadonlyArray<string>, input = '{"contentTables":true}\n') =>
        Effect.scoped(Effect.flatMap(spawnPreview(args), (preview) => preview.finish(input)));
      const stopped = listing(home);
      const noServer = yield* refused(["--base-dir", home]);
      assert.notEqual(noServer.code, 0);
      assert.deepEqual(noServer.stdout, []);
      assert.deepEqual(listing(home), stopped);

      const writer = yield* Effect.acquireRelease(
        Effect.sync(() => {
          const db = new NodeSqlite.DatabaseSync(dbPath);
          db.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          return db;
        }),
        (db) => Effect.sync(() => db.close()),
      );
      for (const [args, input] of [
        [["--base-dir", home], '{"cascade":[],"extra":1}\n'],
        [["--base-dir", home], "\n"],
        [["--base-dir", home, "--db-file", dbPath], undefined],
      ] as const) {
        const result = yield* refused(args, input);
        assert.notEqual(result.code, 0);
        assert.deepEqual(result.stdout, []);
      }

      // A running process checks the migration level in every request.
      const live = yield* spawnPreview(["--base-dir", home]);
      assert.isNull((yield* live.ask({ purgeTiming: true })).purgeTiming);

      const head = writer
        .prepare("SELECT name FROM effect_sql_migrations WHERE migration_id = ?")
        .get(BUILD_MIGRATION_HEAD)!.name as string;
      const older = `DELETE FROM effect_sql_migrations WHERE migration_id = ${BUILD_MIGRATION_HEAD}`;
      writer.exec(older);
      const moved = yield* live.finish('{"contentTables":true}\n');
      assert.notEqual(moved.code, 0);
      assert.deepEqual(moved.stdout, []);
      assert.include(moved.stderr, "migration");

      for (const change of [
        older,
        `INSERT INTO effect_sql_migrations (migration_id, name) VALUES
        (${BUILD_MIGRATION_HEAD}, '${head}'), (${BUILD_MIGRATION_HEAD + 1}, 'Later')`,
      ]) {
        writer.exec(change);
        const files = listing(home);
        const [db, wal] = [hash(dbPath), hash(`${dbPath}-wal`)];
        const result = yield* refused(["--base-dir", home]);
        assert.notEqual(result.code, 0);
        assert.deepEqual(result.stdout, []);
        assert.include(result.stderr, "migration");
        assert.deepEqual(listing(home), files);
        assert.deepEqual([hash(dbPath), hash(`${dbPath}-wal`)], [db, wal]);
      }

      // --db-file refuses a copy with a -wal, also through a link; --base-dir needs both files.
      const links = yield* tempDir("t3-deletion-preview-link-");
      const link = NodePath.join(links, "link.sqlite");
      NodeFS.symlinkSync(dbPath, link);
      const lone = dbPathOf(NodePath.join(links, "home"));
      NodeFS.mkdirSync(NodePath.dirname(lone), { recursive: true });
      NodeFS.writeFileSync(lone, "");
      NodeFS.writeFileSync(`${lone}-wal`, "");
      for (const [args, message] of [
        [["--db-file", dbPath], "-wal"],
        [["--db-file", link], "-wal"],
        [["--base-dir", NodePath.join(links, "home")], "-shm is missing"],
      ] as const) {
        const result = yield* refused(args);
        assert.notEqual(result.code, 0);
        assert.include(result.stderr, message);
      }
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
