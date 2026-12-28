// fork:thread-deletion-preview: answers what T3's own delete and purge rules decide, read-only, so
// a clean-up job never keeps its own copy of them. The database modules load only when it runs.
import { ThreadId } from "@t3tools/contracts";
import * as Console from "effect/Console";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as References from "effect/References";
import * as Runtime from "effect/Runtime";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import { Command, Flag } from "effect/cli";

import packageJson from "../../package.json" with { type: "json" };
import { deriveServerPaths } from "../config.ts";
import type { PurgeableThreads } from "../orchestration-v2/ThreadDeletionPreview.ts";
import { resolveBaseDir } from "../os-jank.ts";
import { baseDirFlag } from "./serverFlags.ts";

export class ThreadDeletionPreviewError extends Schema.TaggedError<ThreadDeletionPreviewError>()(
  "ThreadDeletionPreviewError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override readonly [Runtime.errorReported] = false;
}

const Request = Schema.Struct({
  cascade: Schema.optional(Schema.Array(ThreadId)),
  purge: Schema.optional(Schema.Array(ThreadId)),
  contentTables: Schema.optional(Schema.Literal(true)),
  purgeTiming: Schema.optional(Schema.Literal(true)),
});
const decodeRequest = Schema.decodeUnknownEffect(Schema.fromJsonString(Request), {
  onExcessProperty: "error",
});

interface Flags {
  readonly baseDir: string | undefined;
  readonly dbFile: string | undefined;
}

class ThreadReadError extends Schema.TaggedError<ThreadReadError>()("ThreadReadError", {
  threadId: ThreadId,
  cause: Schema.optional(Schema.Defect()),
}) {
  override readonly [Runtime.errorReported] = false;
  override get message(): string {
    return `Could not read thread ${this.threadId}.`;
  }
}

const isPreviewError = Schema.is(Schema.Union([ThreadDeletionPreviewError, ThreadReadError]));

const refuse = (message: string) => Effect.fail(new ThreadDeletionPreviewError({ message }));

const openDatabase = Effect.fn("cli.thread.deletionPreview.open")(function* (flags: Flags) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  if (flags.baseDir !== undefined && flags.dbFile !== undefined) {
    return yield* refuse("Pass only one of --base-dir and --db-file.");
  }
  if ([flags.baseDir, flags.dbFile].some((flag) => flag?.trim() === "")) {
    return yield* refuse("--base-dir and --db-file must not be blank.");
  }
  // SQLite keeps the -wal and -shm beside a link's target.
  if (flags.dbFile !== undefined) {
    const dbFile = yield* fs.realPath(path.resolve(flags.dbFile));
    // Immutable reads skip the WAL, so a copy with one would answer from stale pages.
    const wal = `${dbFile}-wal`;
    if ((yield* fs.exists(wal)) && (yield* fs.stat(wal)).size > 0) {
      return yield* refuse(`${dbFile} has a -wal beside it; --db-file reads frozen copies only.`);
    }
    const url = yield* path.toFileUrl(dbFile);
    return { dbPath: dbFile, filename: `${url.href}?immutable=1`, live: false };
  }
  if (flags.baseDir === undefined) return yield* refuse("Pass --base-dir or --db-file.");
  const paths = yield* deriveServerPaths(yield* resolveBaseDir(flags.baseDir), undefined, {
    baseDirIsExplicit: true,
  });
  const dbPath = yield* fs.realPath(paths.dbPath);
  // A read-only open of a WAL database with no -wal or -shm creates them.
  for (const suffix of ["-wal", "-shm"]) {
    if (!(yield* fs.exists(`${dbPath}${suffix}`))) {
      return yield* refuse(`${dbPath}${suffix} is missing: no T3 server has the database open.`);
    }
  }
  return { dbPath, filename: dbPath, live: true };
});

const run = Effect.fn("cli.thread.deletionPreview")(function* (flags: Flags) {
  const database = yield* openDatabase(flags);
  const [
    NodeSqliteClient,
    Migrations,
    ProjectionStore,
    ProjectionMaintenance,
    { makeDeletionCascade, PurgeableThreadsReceiver },
  ] = yield* Effect.promise(() =>
    Promise.all([
      import("@t3tools/shared/nodeSqliteClient"),
      import("../persistence/Migrations.ts"),
      import("../orchestration-v2/ProjectionStore.ts"),
      import("../orchestration-v2/ProjectionMaintenance.ts"),
      import("../orchestration-v2/ThreadDeletionPreview.ts"),
    ]),
  );
  const sql = Context.get(
    yield* Layer.build(NodeSqliteClient.layer({ filename: database.filename, readonly: true })),
    SqlClient.SqlClient,
  );
  // T3's read-only client sets no busy timeout; the live server may hold the write lock.
  if (database.live) yield* sql`PRAGMA busy_timeout = 5000`;
  const requireMigrationHead = Effect.gen(function* () {
    const { latest, preview } = yield* Migrations.checkMigrations().pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.mapError((cause) => new ThreadDeletionPreviewError({ message: cause.message, cause })),
    );
    if (preview || latest !== Migrations.BUILD_MIGRATION_HEAD) {
      return yield* refuse(
        `${database.dbPath} is at migration ${latest}${preview ? " (preview)" : ""}; this build reads only migration ${Migrations.BUILD_MIGRATION_HEAD}.`,
      );
    }
  });
  yield* requireMigrationHead;

  const received = yield* Ref.make(Option.none<PurgeableThreads>());
  const services = yield* Layer.build(
    Layer.merge(ProjectionStore.layer, ProjectionMaintenance.layer),
  ).pipe(
    Effect.provideService(SqlClient.SqlClient, sql),
    Effect.provideService(PurgeableThreadsReceiver, {
      receive: (check) => Ref.set(received, Option.some(check)),
    }),
  );
  const purgeable = Option.getOrUndefined(yield* Ref.get(received));
  if (purgeable === undefined) {
    return yield* Effect.die("ProjectionMaintenance did not hand over its purge check.");
  }
  const projectionStore = Context.get(services, ProjectionStore.ProjectionStoreV2);
  const deletedAt = (threadId: ThreadId) =>
    projectionStore.findThread(threadId).pipe(Effect.map((thread) => thread?.deletedAt));

  const cascade = Effect.fnUntraced(function* (threadIds: ReadonlyArray<ThreadId>) {
    // A family's rows depend only on its root, so one request reads each family once, not once per chat.
    const families = new Map<
      ThreadId,
      Effect.Success<ReturnType<typeof projectionStore.listLiveNestedThreads>>
    >();
    const { liveDeletionCascadeIds } = makeDeletionCascade(
      {
        ...projectionStore,
        listLiveNestedThreads: Effect.fnUntraced(function* (threadId) {
          const root = (yield* projectionStore.getThread(threadId)).lineage.rootThreadId;
          const rows =
            families.get(root) ?? (yield* projectionStore.listLiveNestedThreads(threadId));
          families.set(root, rows);
          return rows;
        }),
      },
      ThreadReadError,
    );
    const answers: Record<string, ReadonlyArray<ThreadId> | null> = Object.create(null);
    for (const threadId of threadIds) {
      answers[threadId] =
        (yield* deletedAt(threadId)) === null ? yield* liveDeletionCascadeIds(threadId) : null;
    }
    return answers;
  });

  // T3's sweep list is what it would purge next; its check after a delete tells done from held.
  const purge = Effect.fnUntraced(function* (threadIds: ReadonlyArray<ThreadId>) {
    const pending = (yield* purgeable(undefined)).map((row) => row.thread_id);
    const sweep = new Set(pending);
    const asked: Record<string, "pending" | "done" | "held" | null> = Object.create(null);
    for (const threadId of threadIds) {
      if (sweep.has(threadId)) {
        asked[threadId] = "pending";
      } else if (((yield* deletedAt(threadId)) ?? null) === null) {
        asked[threadId] = null;
      } else {
        const listed = (yield* purgeable(threadId)).some((row) => row.thread_id === threadId);
        asked[threadId] = listed ? "done" : "held";
      }
    }
    return { pending, asked };
  });

  const purgeTiming = Effect.fnUntraced(function* () {
    const [latest] = yield* sql<{ readonly thread_id: ThreadId }>`
      SELECT thread_id FROM orchestration_v2_projection_threads
      WHERE deleted_at IS NOT NULL
      ORDER BY deleted_at DESC, thread_id DESC
      LIMIT 1
    `;
    if (latest === undefined) return null;
    let fastest = Infinity;
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const [elapsed] = yield* Effect.timed(purgeable(latest.thread_id));
      fastest = Math.min(fastest, Duration.toMillis(elapsed) / 1000);
    }
    return { threadId: latest.thread_id, seconds: fastest };
  });

  const answer = Effect.fnUntraced(function* (line: string) {
    const request = yield* decodeRequest(line).pipe(
      Effect.mapError(
        (cause) => new ThreadDeletionPreviewError({ message: "Malformed request.", cause }),
      ),
    );
    if (Object.keys(request).length === 0) return yield* refuse("The request asks for nothing.");
    return yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* requireMigrationHead;
        return {
          version: packageJson.version,
          ...(request.cascade === undefined ? {} : { cascade: yield* cascade(request.cascade) }),
          ...(request.purge === undefined ? {} : { purge: yield* purge(request.purge) }),
          ...(request.contentTables === undefined
            ? {}
            : { contentTables: ProjectionMaintenance.DELETED_THREAD_CONTENT_TABLES }),
          ...(request.purgeTiming === undefined ? {} : { purgeTiming: yield* purgeTiming() }),
        };
      }),
    );
  });

  const stdio = yield* Stdio.Stdio;
  yield* stdio.stdin.pipe(
    Stream.decodeText(),
    Stream.splitLines,
    Stream.runForEach((line) =>
      answer(line).pipe(Effect.flatMap((reply) => Console.log(JSON.stringify(reply)))),
    ),
  );
}, Effect.scoped);

export const threadDeletionPreviewCommand = Command.make("deletion-preview", {
  baseDir: baseDirFlag,
  dbFile: Flag.String("db-file").pipe(
    Flag.withDescription("A frozen copy of a T3 database, opened immutable."),
    Flag.optional,
  ),
}).pipe(
  Command.withDescription(
    "Answer from T3's own rules what a delete takes and what a purge does, read-only. One JSON request per stdin line, one JSON line back.",
  ),
  Command.unlisted,
  Command.withHandler(({ baseDir, dbFile }) =>
    run({ baseDir: Option.getOrUndefined(baseDir), dbFile: Option.getOrUndefined(dbFile) }).pipe(
      Effect.tapError((error) =>
        isPreviewError(error) ? Console.error(error.message) : Effect.void,
      ),
      Effect.provideService(References.LogToStderr, true),
    ),
  ),
);
