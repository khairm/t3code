// fork:delegate-quota-refusal
// oxlint-disable-next-line effecttsgo/node-builtin-import -- rewrites the usage file between steps of the test clock
import * as NodeFS from "node:fs";
import { assert, it, vi } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderFailure,
  OrchestrationV2ServerCommand,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Cause from "effect/Cause";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import { readAccountLimits } from "./forkAccountUsage.ts";
import * as forkDelegateQuota from "./forkDelegateQuota.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { ProviderTurnStartError } from "./ProviderTurnStartService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";

const NOW = "1970-01-01T00:00:00.000Z";
const RESET = "1970-01-01T00:20:00.000Z";
const driver = ProviderDriverKind.make("claudeAgent");
const instanceId = ProviderInstanceId.make("t2");
const model = "claude-test";
const parentId = ThreadId.make("thread:parent");
const LIMIT = `Provider t2 has reached its usage limit for claude-test, which resets at ${RESET}.`;
const STOPPED = `${LIMIT} The task was not started. Use another provider instance or model, or try again after the reset.`;
const RESUMES = `${LIMIT} T3 continues this task then.`;
const agent = { createdBy: "agent", creationSource: "mcp" } as const;
const user = { createdBy: "user", creationSource: "web" } as const;
const wake = { createdBy: "agent", creationSource: "server" } as const;

const account = (over: object = {}) => ({
  slug: "t2",
  type: "claude",
  limit_pct: 100,
  last_success: NOW,
  five_pct: null,
  five_resets_at: null,
  seven_pct: 50,
  seven_resets_at: RESET,
  fable_pct: null,
  fable_resets_at: null,
  ...over,
});
const full = account({ seven_pct: 100 });

const makeUsage = Effect.gen(function* () {
  const path = `${yield* checkpointWorkspace("delegate-quota-usage")}/usage.json`;
  const write = (...accounts: ReadonlyArray<object>) =>
    NodeFS.writeFileSync(path, JSON.stringify({ fetched_at: NOW, accounts }));
  write(account());
  const env = ConfigProvider.fromEnv({ env: { PILOT_USAGE_FILE: path } });
  return { write, layer: ConfigProvider.layer(env) };
});

type Dispatch = Extract<OrchestrationV2ServerCommand, { type: "message.dispatch" }>;

/** A parent running on t2, over the real orchestrator, launch queue and MCP service. */
const makeParent = Effect.gen(function* () {
  const usage = yield* makeUsage;
  const cwd = yield* checkpointWorkspace("delegate-quota");
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    settings: {
      autoResumeLimitedThreads: true,
      providerInstances: { [instanceId]: { driver, enabled: true } },
    },
    adapterRegistry: ProviderAdapterRegistry.layerSingle(
      McpToolkitSupport.makeScriptedProviderAdapter({
        instanceId,
        driver,
        model,
        cwd,
        capabilities: ClaudeProviderCapabilities,
        turns,
      }),
    ),
    providerRegistry: ProviderRegistryMock.layer([
      {
        instanceId,
        driver,
        enabled: true,
        installed: true,
        version: "test",
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: NOW,
        models: [{ slug: model, name: "Test", isCustom: false, capabilities: null }],
        slashCommands: [],
        skills: [],
      },
    ]),
  });
  const context = yield* Layer.build(
    Layer.merge(OrchestratorMcpService.layer, UsageLimitRecoveryWorker.layer).pipe(
      Layer.provideMerge(base),
    ),
  );
  const service = Context.get(context, OrchestratorMcpService.OrchestratorMcpService);
  const orchestrator = Context.get(context, Orchestrator.OrchestratorV2);
  const worker = Context.get(context, EffectWorker.OrchestrationEffectWorkerV2);
  const eventSink = Context.get(context, EventSink.EventSinkV2);
  const threadId = parentId;
  const work = worker
    .runOnce({ launchSlot: { capacity: 4, release: Effect.void } })
    .pipe(Effect.repeat({ while: (worked) => worked }), Effect.provide(usage.layer));

  const during = Effect.fnUntraced(function* <A, E, R>(
    action: Effect.Effect<A, E, R>,
    until: (event: OrchestrationV2DomainEvent) => boolean,
  ) {
    const seen = yield* orchestrator
      .streamDomainEventsFrom(yield* eventSink.latestSequence())
      .pipe(Stream.filter(until), Stream.take(1), Stream.runDrain, Effect.forkScoped);
    const result = yield* action;
    yield* work;
    yield* Fiber.join(seen);
    yield* work;
    return result;
  });
  const untilRunning = <A, E, R>(action: Effect.Effect<A, E, R>) =>
    during(
      action,
      (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
    );
  const send = (
    message: Pick<Dispatch, "threadId" | "text" | "createdBy" | "creationSource"> &
      Partial<Pick<Dispatch, "messageId" | "notification" | "delegatedCompletion">>,
  ) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${message.text}`),
      messageId: MessageId.make(`message:${message.text}`),
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      ...message,
    });
  const scopeOf = (id: ThreadId): McpInvocationScope => ({
    environmentId: EnvironmentId.make("env-local"),
    requestNamespace: id,
    thread: { threadId: id, providerSessionId: id, providerInstanceId: instanceId },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  });
  const delegate = (task: string, from = threadId) =>
    service
      .delegateTask(scopeOf(from), {
        task,
        target: { providerInstanceId: instanceId, model },
        mode: "async",
        clientRequestId: task,
      })
      .pipe(Effect.provide(usage.layer));
  const endTurn = Effect.fnUntraced(function* (
    id: ThreadId,
    failure?: OrchestrationV2ProviderFailure,
  ) {
    const { turn, events } = turns.findLast((started) => started.turn.threadId === id)!;
    const providerTurn = (yield* orchestrator.getThreadProjection(id)).providerTurns.at(-1)!;
    const terminal = {
      type: "turn.terminal" as const,
      driver,
      providerThreadId: providerTurn.providerThreadId,
      providerTurnId: providerTurn.id,
      runOrdinal: turn.runOrdinal,
      threadDisposition: "reusable" as const,
    };
    yield* during(
      Queue.offer(
        events,
        failure
          ? { ...terminal, status: "failed", failureItemOrdinal: 1, failure }
          : { ...terminal, status: "completed", failure: null },
      ),
      ({ type, payload }) =>
        type === "run.updated" && payload.id === turn.runId && payload.completedAt !== null,
    );
  });
  const chat = Effect.fnUntraced(function* (id: ThreadId) {
    const { runs, turnItems } = yield* orchestrator.getThreadProjection(id);
    return {
      runs: runs.map(({ status }) => status).join(),
      items: turnItems.flatMap((item) =>
        item.type === "user_message"
          ? [item.text]
          : item.type === "error"
            ? [item.failure.message]
            : [],
      ),
    };
  });
  /** Starts the next task and leaves it waiting in T3's queue. */
  const park = Effect.gen(function* () {
    const parked = yield* Deferred.make<void>();
    const release = Deferred.succeed(parked, undefined);
    const start = yield* worker
      .runOnce({ launchSlot: { capacity: 4, release } })
      .pipe(Effect.provide(usage.layer), Effect.forkScoped);
    yield* Deferred.await(parked);
    return start;
  });
  /** Runs `action` until the parent hears that the task failed, and returns what it hears. */
  const untilTold = Effect.fnUntraced(function* <E, R>(
    taskId: NodeId,
    action: Effect.Effect<unknown, E, R>,
  ) {
    yield* during(
      action,
      ({ type, payload }) =>
        type === "subagent.updated" && payload.id === taskId && payload.status === "failed",
    );
    return (yield* service.taskStatus(scopeOf(threadId), taskId)).summary;
  });

  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create-parent"),
    threadId,
    projectId: ProjectId.make("project:delegate-quota"),
    title: "Parent",
    modelSelection: { instanceId, model },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: cwd,
    ...user,
  });
  yield* untilRunning(send({ threadId, text: "Delegate", ...user }));
  return {
    usage,
    turns,
    orchestrator,
    eventSink,
    /** The account as the parent's list shows it, or as an outside client's does. */
    listed: (client?: McpInvocationScope["client"]) => {
      const scope = scopeOf(threadId);
      return service.capabilities(client ? { ...scope, thread: undefined, client } : scope).pipe(
        Effect.map(({ providers }) => providers[0]!),
        Effect.provide(usage.layer),
      );
    },
    cancel: (taskId: NodeId) =>
      service.cancelTask(scopeOf(threadId), { taskId, clientRequestId: "cancel" }),
    work,
    untilRunning,
    send,
    delegate,
    endTurn,
    chat,
    park,
    untilTold,
  };
});

it.effect("a full account is listed and refused, while a replay still returns its task", () =>
  Effect.gen(function* () {
    const { usage, orchestrator, listed, delegate, untilRunning } = yield* makeParent;
    const accepted = yield* untilRunning(delegate("accepted"));
    usage.write(full);
    const client = { sessionId: "client", label: "client", access: "full-access" } as const;
    for (const caller of [undefined, { ...client, linked: true }]) {
      const marked = yield* listed(caller);
      assert.isFalse(marked.canRunChildTask);
      assert.isFalse(marked.canRunCrossProviderChildTask);
      assert.deepEqual(marked.constraints, [`Usage limit reached; resets at ${RESET}.`]);
    }
    const tool = yield* listed({ ...client, linked: false });
    assert.deepEqual([tool.canRunChildTask, tool.constraints], [true, []]);
    const refusal = yield* Effect.flip(delegate("refused"));
    assert.deepEqual([refusal.code, refusal.message], ["provider_unavailable", STOPPED]);
    assert.equal((yield* delegate("accepted")).taskId, accepted.taskId);
    assert.lengthOf((yield* orchestrator.getThreadProjection(parentId)).subagents, 1);
  }),
);

it.effect.each(["edit", "follow-up"] as const)(
  "a waiting task stops for good with its follow-ups, with one %s still being saved",
  (kind) =>
    Effect.gen(function* () {
      const { usage, delegate, untilRunning, send, endTurn, chat, park, ...parent } =
        yield* makeParent;
      const limited = yield* untilRunning(delegate("limited"));
      yield* endTurn(limited.childThreadId!, {
        class: "usage_limit",
        message: "Claude usage limit reached.",
        code: null,
        retryable: null,
        resetAt: RESET,
      });
      const waiting = yield* delegate("waiting");
      const start = yield* park;
      const cancelled = yield* delegate("cancelled");
      const cancelledStart = yield* park;
      const threadId = waiting.childThreadId!;
      yield* send({ threadId, text: "typed", ...user });
      yield* parent.cancel(cancelled.taskId);
      yield* Fiber.join(cancelledStart);

      const { orchestrator, eventSink } = parent;
      const typed = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
      const command =
        kind === "edit"
          ? orchestrator.dispatch({
              type: "queued-run.edit",
              commandId: CommandId.make("edit"),
              threadId,
              runId: typed.id,
              text: "edited",
            })
          : send({ threadId, text: "agent's", ...agent });
      const prepared = yield* Deferred.make<void>();
      const save = yield* Deferred.make<void>();
      const commit = eventSink.commitCommand;
      vi.spyOn(eventSink, "commitCommand").mockImplementationOnce((input) =>
        Deferred.succeed(prepared, undefined).pipe(
          Effect.andThen(Deferred.await(save)),
          Effect.andThen(commit(input)),
        ),
      );
      const saved = yield* command.pipe(Effect.forkScoped);
      yield* Deferred.await(prepared);
      usage.write(full);
      yield* TestClock.adjust("15 seconds");
      assert.equal((yield* chat(threadId)).runs, "starting,queued");
      const release = Deferred.succeed(save, undefined);
      const told = yield* parent.untilTold(
        waiting.taskId,
        Effect.andThen(release, Fiber.joinAll([saved, start])),
      );
      const stopped = {
        runs: kind === "edit" ? "failed,cancelled" : "failed,cancelled,cancelled",
        items: ["waiting", STOPPED, ...(kind === "edit" ? ["edited"] : ["typed", "agent's"])],
      };
      assert.deepEqual(yield* chat(threadId), stopped);
      assert.equal(told, STOPPED);
      assert.deepEqual((yield* chat(cancelled.childThreadId!)).items, ["cancelled"]);

      // The task the provider limited resumes at the reset, so the stopped one had its chance.
      yield* untilRunning(TestClock.adjust("20 minutes"));
      assert.deepEqual(yield* chat(threadId), stopped);
    }),
);

it.effect.each(["background", "child result"] as const)(
  "a %s wake-up on a full account resumes at the reset with its text",
  (kind) =>
    Effect.gen(function* () {
      const { usage, turns, delegate, untilRunning, send, endTurn, chat, ...parent } =
        yield* makeParent;
      const task = yield* untilRunning(delegate("task"));
      const threadId = task.childThreadId!;
      if (kind === "background") {
        yield* endTurn(threadId);
        const notification = {
          source: { kind: "background_task" },
          outcome: "updated",
          summary: "Background activity updated",
        } as const;
        yield* send({ threadId, text: "build finished", notification, ...wake });
      } else {
        const grandchild = yield* untilRunning(delegate("grandchild", threadId));
        yield* endTurn(threadId);
        yield* endTurn(grandchild.childThreadId!);
        // The test kit leaves out the service that sends the result T3 owes the thread.
        const [run] = (yield* parent.orchestrator.getThreadProjection(threadId)).runs;
        const { generation, messageId, taskIds } = run!.delegatedCompletion!.delivery!;
        const delegatedCompletion = { parentRunId: run!.id, generation, taskIds };
        yield* send({ threadId, text: "result", messageId, delegatedCompletion, ...wake });
      }
      usage.write(full);
      if (kind === "background") yield* parent.work;
      else assert.equal(yield* parent.untilTold(task.taskId, Effect.void), RESUMES);
      const ended = yield* chat(threadId);
      const text = ended.items[1]!;
      assert.include(text, kind === "background" ? "build finished" : "[completed]");
      assert.deepEqual(ended, {
        runs: "completed,failed",
        items: ["task", text, RESUMES],
      });

      yield* untilRunning(TestClock.adjust("20 minutes"));
      assert.include(turns.at(-1)!.turn.message.text, text);
    }),
);

it.effect("T3's own compaction of a finished task on a full account stops for good", () =>
  Effect.gen(function* () {
    const { usage, delegate, untilRunning, send, endTurn, chat, work } = yield* makeParent;
    const threadId = (yield* untilRunning(delegate("task"))).childThreadId!;
    yield* endTurn(threadId);
    usage.write(full);
    yield* send({ threadId, text: "/compact", ...wake });
    yield* work;
    const { runs, items } = yield* chat(threadId);
    assert.deepEqual([runs, items.at(-1)], ["completed,failed", STOPPED]);
  }),
);

it.effect.each([
  { wait: "first", state: "still held", ends: "queue,provider" },
  { wait: "second", state: "still held", ends: "queue,provider" },
  { wait: "first", state: "full", ends: "queue,stop" },
  { wait: "first", state: "free", ends: "queue" },
] as const)(
  "after 5 minutes of T3's own hold, the $wait wait of an account $state ends as $ends",
  ({ wait, state, ends }) =>
    Effect.gen(function* () {
      const usage = yield* makeUsage;
      let blocks: Array<[ProviderInstanceId, string | null]> = [[instanceId, "another model"]];
      const launches = forkDelegateQuota.guard({
        quotaBlocks: Effect.sync(() => blocks),
        acquire: () =>
          wait === "first"
            ? Effect.never
            : Effect.succeed({ valid: Effect.succeed(false), retry: Effect.never }),
        accepted: () => Effect.void,
        observe: () => Effect.void,
        finish: () => Effect.void,
      });
      const starts: Array<string> = [];
      const getTurnStartContext = () =>
        Effect.andThen(
          Effect.sync(() => starts.push("stop")),
          Effect.never,
        );
      const start = yield* forkDelegateQuota.stopFull(
        { getTurnStartContext, getThreadRecords: () => Effect.never },
        undefined as never,
        () => Effect.die("stopped"),
        ({ threadId, runId, launchSlot }) =>
          Effect.gen(function* () {
            starts.push(launchSlot ? "queue" : "provider");
            if (!launchSlot) return;
            const attemptId = RunAttemptId.make("attempt");
            const admission = launches.acquire(instanceId, threadId, attemptId, launchSlot, model);
            yield* (yield* admission).retry;
          }).pipe(
            Effect.scoped,
            Effect.catchCause((cause) =>
              Effect.fail(new ProviderTurnStartError({ runId, cause: Cause.squash(cause) })),
            ),
          ),
      );
      yield* start({
        threadId: ThreadId.make("thread"),
        runId: RunId.make("run"),
        launchSlot: { capacity: 1, release: Effect.void },
      }).pipe(Effect.provide(usage.layer), Effect.forkScoped);
      yield* TestClock.adjust("6 minutes");
      blocks = [[instanceId, model]];
      yield* TestClock.adjust("5 minutes");
      assert.deepEqual(starts, ["queue"]);
      if (state === "full") usage.write(full);
      if (state === "free") blocks = [];
      yield* TestClock.adjust("15 seconds");
      assert.equal(starts.join(), ends);
    }).pipe(Effect.provide(forkDelegateQuota.layerThreadLock)),
);

it.effect(
  "the usage file says which accounts are full, for which model, and when it cannot tell",
  () =>
    Effect.gen(function* () {
      const usage = yield* makeUsage;
      const ask = Effect.fnUntraced(function* (id: string, model = "claude-opus") {
        const limitOf = (yield* readAccountLimits)!;
        const { until, unknown } = limitOf(ProviderInstanceId.make(id), model);
        return unknown ? "unknown" : until === undefined ? "free" : "full";
      }, Effect.provide(usage.layer));
      usage.write(
        account(),
        account({
          slug: "five-hour",
          last_success: "1970-01-01T00:00:00.668938+00:00",
          five_pct: 100,
          five_resets_at: "1970-01-01T00:20:00+00:00",
        }),
        account({ slug: "resets-soon", seven_pct: 100, seven_resets_at: "1970-01-01T00:05:00Z" }),
        account({ slug: "fable-only", fable_pct: 100, fable_resets_at: RESET }),
        account({ slug: "codex", type: "codex", seven_pct: 96 }),
        account({ slug: "codex2", type: "codex", seven_pct: 96, limit_pct: 95 }),
      );
      assert.equal(yield* ask("t2"), "free");
      assert.equal(yield* ask("five-hour"), "full");
      assert.equal(yield* ask("resets-soon"), "free");
      assert.equal(yield* ask("fable-only"), "free");
      assert.equal(yield* ask("fable-only", "claude-fable-5-2"), "full");
      assert.equal(yield* ask("codex-codex"), "free");
      assert.equal(yield* ask("codex-codex2"), "full");
      for (const limit_pct of [undefined, 0, 101]) {
        usage.write(full, account({ slug: "malformed", limit_pct }));
        assert.equal(yield* ask("t2"), "unknown");
      }
      usage.write(full);
      yield* TestClock.adjust("946 seconds");
      assert.equal(yield* ask("t2"), "unknown");
    }),
);
