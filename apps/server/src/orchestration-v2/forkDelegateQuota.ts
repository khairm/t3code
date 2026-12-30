// fork:delegate-quota-refusal
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  idleCompactionOf,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as Data from "effect/Data";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Struct from "effect/Struct";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import type { OrchestratorMcpService } from "../mcp/OrchestratorMcpService.ts";
import type { DelegateLaunches } from "./DelegateLaunches.ts";
import { LONG_LIMIT_MS, readAccountLimits } from "./forkAccountUsage.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import type { ProviderTurnStartServiceV2Shape } from "./ProviderTurnStartService.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

type Launches = DelegateLaunches["Service"];
type McpService = OrchestratorMcpService["Service"];
type Start = ProviderTurnStartServiceV2Shape["start"];
type StartContext = Effect.Success<ReturnType<ProjectionStoreV2Shape["getTurnStartContext"]>>;

const CHECK_MS = 15_000;

/** Ends the wait: the account is full until `until`, or the queue held the start too long. */
class LeaveQueue extends Data.Class<{ readonly until?: number }> {}

const iso = (until: number) => DateTime.formatIso(DateTime.makeUnsafe(until));
const limitText = ({ instanceId, model }: ModelSelection, until: number, resumes = false) =>
  `Provider ${instanceId} has reached its usage limit for ${model}, which resets at ${iso(until)}. ${
    resumes
      ? "T3 continues this task then."
      : "The task was not started. Use another provider instance or model, or try again after the reset."
  }`;

export const refuse = Effect.fn("forkDelegateQuota.refuse")(function* (selection: ModelSelection) {
  const limitOf = yield* readAccountLimits;
  const until = limitOf?.(selection.instanceId, selection.model).until;
  if (until !== undefined)
    return yield* new OrchestratorMcpFailure({
      code: "provider_unavailable",
      message: limitText(selection, until),
    });
});

/** Only agents pick an account from this list; our own tools read any constraint as a broken one. */
export const markFull =
  (isAgentCaller: (scope: McpInvocationScope) => boolean) =>
  <E, R>(make: Effect.Effect<McpService, E, R>) =>
    Effect.map(make, (service): McpService => ({
      ...service,
      capabilities: Effect.fn("forkDelegateQuota.capabilities")(function* (
        ...args: Parameters<McpService["capabilities"]>
      ) {
        const result = yield* service.capabilities(...args);
        const limitOf = isAgentCaller(args[0]) ? yield* readAccountLimits : undefined;
        if (!limitOf) return result;
        const providers = result.providers.map((provider) => {
          const { driverKind, canRunChildTask, constraints } = provider;
          if (!canRunChildTask || !["claudeAgent", "codex"].includes(driverKind)) return provider;
          const { until, unknown } = limitOf(provider.providerInstanceId);
          if (until !== undefined)
            return {
              ...provider,
              canRunChildTask: false,
              canRunCrossProviderChildTask: false,
              constraints: [...constraints, `Usage limit reached; resets at ${iso(until)}.`],
            };
          return unknown === undefined
            ? provider
            : { ...provider, constraints: [...constraints, `Usage unknown: ${unknown}.`] };
        });
        return { ...result, providers };
      }),
    }));

export const guard = (launches: Launches): Launches => ({
  ...launches,
  acquire: (...args) => {
    const [instanceId, , , , model] = args;
    const watch = Effect.gen(function* () {
      for (let held = 0; ;) {
        const limitOf = yield* readAccountLimits;
        if (!limitOf) return yield* Effect.never;
        const { until } = limitOf(instanceId, model);
        if (until !== undefined) return yield* Effect.die(new LeaveQueue({ until }));
        const blocked = (yield* launches.quotaBlocks).some(
          ([id, only]) => id === instanceId && (only === null || only === model),
        );
        if (!blocked) held = 0;
        else if (held++ >= LONG_LIMIT_MS / CHECK_MS) return yield* Effect.die(new LeaveQueue({}));
        yield* Effect.sleep(CHECK_MS);
      }
    });
    const orLeave = <A, E, R>(wait: Effect.Effect<A, E, R>) => Effect.raceFirst(watch, wait);
    return orLeave(launches.acquire(...args)).pipe(
      Effect.map(({ valid, retry }) => ({ valid, retry: orLeave(retry) })),
    );
  },
});

/** Someone asked for this; T3 did not write it to wake or resume a task. */
const isRequest = (message: StartContext["messages"][number] | undefined) =>
  message !== undefined &&
  (!["server", "provider"].includes(message.creationSource) ||
    // T3's own /compact of a finished task leaves nothing to resume.
    idleCompactionOf(message) !== undefined);

/** The write that stops a start, or nothing when the provider should answer it instead. */
const stopWrite = Effect.fnUntraced(function* (
  store: Pick<ProjectionStoreV2Shape, "getTurnStartContext" | "getThreadRecords">,
  ids: IdAllocator.IdAllocatorV2["Service"],
  { threadId, runId }: Parameters<Start>[0],
  until: number,
) {
  const context = yield* store.getTurnStartContext(threadId, runId);
  const run = context.runs.find(({ id }) => id === runId);
  const rootNode = context.nodes.find(({ id }) => id === run?.rootNodeId);
  const attempt = context.attempts.find(({ id }) => id === run?.activeAttemptId);
  const asked = context.messages.find(({ id }) => id === run?.userMessageId);
  // A wake Claude began by itself only reads what its session already holds.
  if (!run || !rootNode || !attempt || !asked || asked.creationSource === "provider") return;
  const { runs } = yield* store.getThreadRecords(threadId, ["runs"], { runStatuses: ["queued"] });
  const queue = yield* store.getThreadRecords(threadId, ["attempts", "nodes", "messages"], {
    attemptIds: runs.flatMap(({ activeAttemptId }) => activeAttemptId ?? []),
    nodeIds: runs.flatMap(({ rootNodeId }) => rootNodeId ?? []),
    messageIds: runs.map(({ userMessageId }) => userMessageId),
  });
  const waiting = runs.map((queued) => ({
    queued,
    queuedAttempt: queue.attempts.find(({ id }) => id === queued.activeAttemptId)!,
    node: queue.nodes.find(({ id }) => id === queued.rootNodeId)!,
    message: queue.messages.find(({ id }) => id === queued.userMessageId),
  }));
  const resumes = !isRequest(asked) || !waiting.every(({ message }) => isRequest(message));
  const now = yield* DateTime.now;
  const settled = { status: "cancelled" as const, completedAt: now };
  // The chat entry is what T3 shows, and what it hands the provider when the task goes on.
  const inChat = (message: typeof asked) => {
    const joined = {
      ...Struct.omit(message, ["followsThreadSelection"]),
      runId,
      nodeId: rootNode.id,
      updatedAt: now,
    };
    const item: OrchestrationV2TurnItem = {
      ...Struct.omit(joined, ["role", "streaming", "createdAt"]),
      id: ids.derive.userTurnItem({ messageId: message.id }),
      providerThreadId: run.providerThreadId,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "completed",
      title: null,
      startedAt: now,
      completedAt: now,
      type: "user_message",
      messageId: message.id,
      inputIntent: message === asked ? "turn_start" : "promoted_queued_to_steer",
    };
    return [
      { type: "message.updated" as const, runId, payload: joined },
      { type: "turn-item.updated" as const, runId, payload: item },
    ];
  };
  const updates = resumes
    ? inChat(asked)
    : waiting.flatMap(({ queued, queuedAttempt, node, message }) => [
        {
          type: "run.updated" as const,
          runId: queued.id,
          payload: {
            ...Struct.omit(queued, ["steerWhenReadyRunId"]),
            ...settled,
            queuePosition: null,
          },
        },
        {
          type: "run-attempt.updated" as const,
          runId: queued.id,
          payload: { ...queuedAttempt, ...settled },
        },
        { type: "node.updated" as const, runId: queued.id, payload: { ...node, ...settled } },
        ...inChat(message!),
      ]);
  return {
    run,
    rootNode,
    attempt,
    turnItems: context.turnItems,
    signal: "fork-delegate-quota",
    status: "failed" as const,
    now,
    // Without a start time T3 would report the task's previous result to its parent.
    startedAt: now,
    providerInstanceId: run.providerInstanceId,
    itemProviderThreadId: run.providerThreadId,
    item: {
      type: "error" as const,
      title: "Usage limit reached",
      failure: makeProviderFailure({
        class: "usage_limit",
        message: limitText(run.modelSelection, until, resumes),
        // T3 resumes from resetAt; a stopped request may have moved to another account.
        resetAt: resumes ? iso(until) : null,
      }),
    },
    additionalEvents: yield* Effect.forEach(updates, (update) =>
      Effect.map(ids.allocate.event({ threadId }), (id): OrchestrationV2DomainEvent => ({
        ...update,
        id,
        threadId,
        providerInstanceId: run.providerInstanceId,
        occurredAt: now,
      })),
    ),
  };
}, Effect.orDie);
type StopWrite = NonNullable<Effect.Success<ReturnType<typeof stopWrite>>>;

/** Memoized by reference: the lock every command on a thread holds from its reads to its commit. */
export const layerThreadLock = ThreadCommandExecutor.layer;

export const stopFull = Effect.fnUntraced(function* <E>(
  store: Parameters<typeof stopWrite>[0],
  ids: Parameters<typeof stopWrite>[1],
  writeBeforeStart: (input: StopWrite) => Effect.Effect<unknown, E>,
  start: Start,
) {
  const { withLock } = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const stop = Effect.fnUntraced(function* (input: Parameters<Start>[0], until: number) {
    const write = yield* stopWrite(store, ids, input, until);
    if (write) yield* Effect.orDie(writeBeforeStart(write));
    return write !== undefined;
  });
  const startOrStop: Start = (input) =>
    start(input).pipe(
      Effect.catch(
        Effect.fnUntraced(function* (error) {
          if (!(error.cause instanceof LeaveQueue)) return yield* error;
          const { until } = error.cause;
          if (until !== undefined && (yield* withLock(input.threadId, stop(input, until)))) return;
          // Skips the queue, so the provider answers and T3's own limit handling applies.
          yield* start({ ...input, launchSlot: undefined });
        }),
      ),
    );
  return startOrStop;
});
