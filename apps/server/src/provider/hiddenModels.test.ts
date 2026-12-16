// fork:block-hidden-models
import { expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  ProviderDriverKind,
  ProviderInstanceId,
} from "@t3tools/contracts";

import { isModelHidden } from "./hiddenModels.ts";

const claude = ProviderInstanceId.make("claude-work");
const settings = (
  hiddenModels: ReadonlyArray<string>,
  customModels: ReadonlyArray<string> = [],
) => ({
  ...DEFAULT_SERVER_SETTINGS,
  providerInstances: {
    [claude]: { driver: ProviderDriverKind.make("claudeAgent"), config: { customModels } },
  },
  providerModelPreferences: { [claude]: { hiddenModels, modelOrder: [] } },
});

it("matches hidden rows exactly, through aliases, except custom models", () => {
  const mythos = settings(["claude-mythos-5-2"]);
  expect(isModelHidden(mythos, claude, "claude-mythos-5-2")).toBe(true);
  expect(isModelHidden(mythos, claude, "claude-mythos-5-2[1m]")).toBe(false);

  const fable = settings(["claude-fable-5-1"]);
  expect(isModelHidden(fable, claude, "fable-5.1")).toBe(true);
  expect(isModelHidden(fable, claude, "fable-5.1", "claude-fable-5-1")).toBe(true);

  expect(
    isModelHidden(settings(["my-proxy-model"], ["my-proxy-model"]), claude, "my-proxy-model"),
  ).toBe(false);
  expect(isModelHidden(settings(["claude-retired-1"]), claude, "claude-retired-1")).toBe(true);
});
