// fork:block-hidden-models
import { expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  ProviderDriverKind,
  ProviderInstanceId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { requireVisibleModel } from "../mcp/agentModelSelection.ts";
import { isModelHidden } from "./hiddenModels.ts";

const claude = ProviderInstanceId.make("claude-work");
const agy = ProviderInstanceId.make("antigravity");
const settings = (
  hiddenModels: ReadonlyArray<string>,
  customModels: ReadonlyArray<string> = [],
) => ({
  ...DEFAULT_SERVER_SETTINGS,
  providerInstances: {
    [claude]: { driver: ProviderDriverKind.make("claudeAgent"), config: { customModels } },
    [agy]: { driver: ProviderDriverKind.make("antigravity") },
  },
  providerModelPreferences: {
    [claude]: { hiddenModels, modelOrder: [] },
    [agy]: { hiddenModels, modelOrder: [] },
  },
});

it("matches hidden rows exactly, through aliases, except custom models", () => {
  const mythos = settings(["claude-mythos-5-2"]);
  expect(isModelHidden(mythos, claude, "claude-mythos-5-2")).toBe(true);
  expect(isModelHidden(mythos, claude, "claude-mythos-5-2[1m]")).toBe(false);
  expect(isModelHidden(mythos, claude, "Claude-Mythos-5-2")).toBe(true);

  const fable = settings(["claude-fable-5-1"]);
  expect(isModelHidden(fable, claude, "fable-5.1")).toBe(true);
  expect(isModelHidden(fable, claude, "claude-fable-5-1[1m]")).toBe(true);
  expect(isModelHidden(settings(["claude-x-1"]), claude, "x-alias", ["claude-x-1"])).toBe(true);

  expect(
    isModelHidden(settings(["my-proxy-model"], ["my-proxy-model"]), claude, "my-proxy-model"),
  ).toBe(false);
  expect(
    isModelHidden(settings(["claude-fable-5-1"], ["claude-fable-5-1"]), claude, "fable-5.1"),
  ).toBe(true);
  expect(isModelHidden(settings(["claude-retired-1"]), claude, "claude-retired-1")).toBe(true);
});

it.effect("refuses an Antigravity 1.3 id whose family is hidden", () =>
  Effect.gen(function* () {
    const provider = {
      instanceId: agy,
      driver: ProviderDriverKind.make("antigravity"),
      enabled: true,
      installed: true,
      version: "test",
      status: "ready" as const,
      auth: { status: "authenticated" as const },
      checkedAt: "2026-12-16T00:00:00.000Z",
      models: ["gemini-3.8-flash", "gemini-3.8-pro"].map((slug) => ({
        slug,
        name: slug,
        isCustom: false,
        capabilities: null,
      })),
      slashCommands: [],
      skills: [],
    };
    const error = yield* requireVisibleModel(
      settings(["gemini-3.8-flash"]),
      { instanceId: agy, model: "gemini-3.8-flash-high" },
      provider,
    ).pipe(Effect.flip);
    expect(error.code).toBe("capability_denied");
  }),
);
