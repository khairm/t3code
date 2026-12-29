// fork:thread-deletion-preview: T3's delete cascade, moved word for word out of Orchestrator.ts so
// `t3 thread deletion-preview` can run it without building the orchestrator, and the hook that hands
// that command ProjectionMaintenance's own purge check. Never import Orchestrator.ts here.
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type * as SqlError from "effect/sql/SqlError";

import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

export const makeDeletionCascade = <E>(
  projectionStore: ProjectionStoreV2Shape,
  OrchestratorProjectionError: new (args: { threadId: ThreadId; cause: unknown }) => E,
) => {
  const liveSideChatIds = Effect.fn("Orchestrator.liveSideChatIds")(
    function* (threadId: ThreadId) {
      const { contextTransfers } = yield* projectionStore
        .getThreadRecords(threadId, ["contextTransfers"])
        .pipe(
          Effect.catchTags({
            ProjectionStoreThreadNotFoundError: () => Effect.succeed({ contextTransfers: [] }),
          }),
        );
      const sideChatIds: Array<ThreadId> = [];
      for (const transfer of contextTransfers) {
        if (transfer.type !== "fork" || transfer.sourceThreadId !== threadId) continue;
        const child = yield* projectionStore.findThread(transfer.targetThreadId);
        if (child?.lineage.sideChat === true && child.deletedAt === null) {
          sideChatIds.push(child.id);
        }
      }
      return sideChatIds;
    },
    (effect, threadId) =>
      effect.pipe(Effect.mapError((cause) => new OrchestratorProjectionError({ threadId, cause }))),
  );

  const liveDeletionCascadeIds = Effect.fn("Orchestrator.liveDeletionCascadeIds")(function* (
    threadId: ThreadId,
  ) {
    const sideChatIds = yield* liveSideChatIds(threadId);
    const nested = yield* projectionStore
      .listLiveNestedThreads(threadId)
      .pipe(Effect.mapError((cause) => new OrchestratorProjectionError({ threadId, cause })));
    const visited = new Set([threadId, ...sideChatIds]);
    const queue = [threadId, ...sideChatIds];
    for (let index = 0; index < queue.length; index += 1) {
      for (const child of nested) {
        if (child.parentThreadId !== queue[index] || visited.has(child.threadId)) continue;
        visited.add(child.threadId);
        queue.push(child.threadId);
      }
    }
    return queue.slice(1);
  });
  return { liveSideChatIds, liveDeletionCascadeIds };
};

export type PurgeableThreads = (
  deletedThreadId: ThreadId | undefined,
) => Effect.Effect<ReadonlyArray<{ readonly thread_id: string }>, SqlError.SqlError>;

/** Provided only by `t3 thread deletion-preview`; the server never provides it. */
export class PurgeableThreadsReceiver extends Context.Service<
  PurgeableThreadsReceiver,
  { readonly receive: (purgeableThreads: PurgeableThreads) => Effect.Effect<void> }
>()("t3/orchestration-v2/ThreadDeletionPreview/PurgeableThreadsReceiver") {}

export const exposePurgeableThreads = (purgeableThreads: PurgeableThreads) =>
  Effect.serviceOption(PurgeableThreadsReceiver).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.void,
        onSome: (receiver) => receiver.receive(purgeableThreads),
      }),
    ),
  );
