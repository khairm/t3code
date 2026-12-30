// fork:delegate-quota-refusal
// oxlint-disable-next-line effecttsgo/node-builtin-import -- the FileSystem service would need edits to the upstream layers that call this
import * as NodeFS from "node:fs";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { claudeScopedWindowId, windowLimitsModel } from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Config from "effect/Config";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

export const LONG_LIMIT_MS = 5 * 60_000;
const STALE_MS = 945_000; // the usage skill's limit

const FABLE_WINDOW = { id: claudeScopedWindowId("Fable") };

const Percent = Schema.NullOr(Schema.Finite);
const Time = Schema.NullOr(Schema.DateTimeUtcFromString);
const decodeUsage = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      fetched_at: Schema.DateTimeUtcFromString,
      accounts: Schema.Array(
        Schema.Struct({
          slug: Schema.String,
          type: Schema.Literals(["claude", "codex"]),
          limit_pct: Schema.Finite.check(
            Schema.isBetween({ minimum: 0, exclusiveMinimum: true, maximum: 100 }),
          ),
          last_success: Time,
          five_pct: Percent,
          five_resets_at: Time,
          seven_pct: Percent,
          seven_resets_at: Time,
          fable_pct: Percent,
          fable_resets_at: Time,
        }),
      ),
    }),
  ),
);

class UsageFileUnreadable extends Schema.TaggedError<UsageFileUnreadable>()("UsageFileUnreadable", {
  cause: Schema.Defect(),
}) {}

type AccountLimit = { readonly until?: number; readonly unknown?: string };
type LimitOf = (instanceId: ProviderInstanceId, model?: string) => AccountLimit;

/** What the account pilot last read; no `model` asks about the whole account. Undefined when off. */
export const readAccountLimits = Effect.gen(function* () {
  const path = Option.getOrUndefined(yield* Config.option(Config.String("PILOT_USAGE_FILE")));
  if (path === undefined) return;
  const usage = yield* decodeUsage(
    yield* Effect.try({
      try: () => NodeFS.readFileSync(path, "utf8"),
      catch: (cause) => new UsageFileUnreadable({ cause }),
    }),
  );
  const now = yield* Clock.currentTimeMillis;
  const stale = (at: DateTime.Utc | null) =>
    at === null || now - DateTime.toEpochMillis(at) > STALE_MS;
  const limitOf: LimitOf = (instanceId, model) => {
    const row = usage.accounts.find(
      ({ slug, type }) => (type === "codex" ? `codex-${slug}` : slug) === instanceId,
    );
    if (!row) return { unknown: "the account pilot does not list this account" };
    if (stale(usage.fetched_at) || stale(row.last_success))
      return { unknown: "the account pilot has not read this account for over 15 minutes" };
    const resetOf = (used: number | null, resets: DateTime.Utc | null) =>
      used !== null && used >= row.limit_pct && resets ? DateTime.toEpochMillis(resets) : 0;
    const until = Math.max(
      resetOf(row.five_pct, row.five_resets_at),
      resetOf(row.seven_pct, row.seven_resets_at),
      windowLimitsModel(FABLE_WINDOW, model ?? null)
        ? resetOf(row.fable_pct, row.fable_resets_at)
        : 0,
    );
    return until - now > LONG_LIMIT_MS ? { until } : {};
  };
  return limitOf;
}).pipe(
  Effect.catch((cause) =>
    Effect.logError("fork:delegate-quota-refusal cannot read account usage", cause).pipe(
      Effect.as<LimitOf>(() => ({ unknown: "the account pilot's usage file is unreadable" })),
    ),
  ),
);
