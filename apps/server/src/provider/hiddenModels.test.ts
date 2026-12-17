// fork:block-hidden-models
import { expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import { upsertProviderWorkspaceSnapshot } from "./ProviderRegistry.ts";
import { isModelHidden, makePicker, presentModels } from "./hiddenModels.ts";

const claude = ProviderInstanceId.make("claude-work");
const codex = ProviderInstanceId.make("codex-work");
const pi = ProviderInstanceId.make("pi");
const driver = ProviderDriverKind.make("claudeAgent");
const settings = (allowedModels: unknown) => ({
  ...DEFAULT_SERVER_SETTINGS,
  providerInstances: {
    [claude]: { driver, config: { allowedModels, customModels: ["my-proxy"] } },
  },
});

it("checks aliases and Claude context variants in the direction the list permits", () => {
  const policy = settings(["claude-fable-5-1", "claude-mythos-5-2[1m]"]);
  for (const name of [
    "Claude-Fable-5-1",
    "fable-5.1",
    "claude-fable-5-1[1m]",
    "claude-mythos-5-2[1m]",
  ]) {
    expect(isModelHidden(policy, claude, name)).toBe(false);
  }
  for (const name of ["claude-mythos-5-2", "gpt-9-sol", "my-proxy", "unknown[1m]"]) {
    expect(isModelHidden(policy, claude, name)).toBe(true);
  }
  expect(isModelHidden(settings(["other"]), claude, "fable-5.1")).toBe(true);
});

it("fails closed for empty or malformed lists and respects old preferences without a list", () => {
  for (const list of [[], null, "my-proxy", ["my-proxy", 7]]) {
    expect(isModelHidden(settings(list), claude, "my-proxy")).toBe(true);
  }
  const legacy = {
    ...DEFAULT_SERVER_SETTINGS,
    providerModelPreferences: { [pi]: { hiddenModels: ["old"], modelOrder: [] } },
  };
  expect(isModelHidden(legacy, pi, "old")).toBe(true);
  expect(isModelHidden(legacy, pi, "new")).toBe(false);
});

const row = (slug: string, isCustom = false) => ({
  slug,
  name: slug,
  isCustom,
  capabilities: null,
});
const notice = (slug: string) => ({ slug, name: slug, minVersion: "2" });
const provider: ServerProvider = {
  instanceId: codex,
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: "1",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-12-16T00:00:00.000Z",
  slashCommands: [],
  skills: [],
  models: [row("astra"), row("sol"), row("proxy", true), row("keep", true)],
  updateRequiredModels: [notice("future")],
};
const policy = {
  ...DEFAULT_SERVER_SETTINGS,
  providerInstances: {
    [codex]: {
      driver: provider.driver,
      config: { allowedModels: ["astra", "keep"], customModels: ["proxy", { slug: "keep" }] },
    },
  },
  providerModelPreferences: { [codex]: { hiddenModels: ["retired", "sol"], modelOrder: ["keep"] } },
};

it("keeps saved rows but removes unlisted custom definitions and update notices", () => {
  const unmanaged = { ...provider, instanceId: pi, driver: ProviderDriverKind.make("pi") };
  const view = presentModels(policy, [provider, unmanaged]);
  expect(view.providers[1]).toBe(unmanaged);
  expect(view.providers[0]?.models).toEqual([
    row("astra"),
    row("sol"),
    row("proxy"),
    row("keep", true),
  ]);
  expect(view.providers[0]?.updateRequiredModels).toEqual([]);
  expect(view.settings.providerModelPreferences?.[codex]).toEqual({
    hiddenModels: ["sol", "proxy"],
    modelOrder: ["keep"],
  });
  expect(view.settings.providerInstances[codex]?.config).toMatchObject({
    customModels: [{ slug: "keep" }],
  });
  expect(provider.models[2]?.isCustom).toBe(true);
  expect(policy.providerInstances[codex]?.config.customModels).toHaveLength(2);
});

it.effect(
  "queues new workspace preferences before returning the refreshed rows with unchanged settings",
  () =>
    Effect.gen(function* () {
      const picker = yield* makePicker(Effect.succeed(policy), Effect.succeed([provider]));
      const changes = yield* picker.subscribe;
      const snapshot = {
        cwd: "/repo",
        checkedAt: provider.checkedAt,
        slashCommands: [],
        skills: [],
        models: [row("astra"), row("new", true)],
      };
      const refreshed = yield* picker.refresh([
        {
          ...provider,
          workspaceSnapshots: [snapshot],
          updateRequiredModels: [notice("future"), notice("astra")],
        },
      ]);
      const updated = yield* Stream.empty.pipe(changes(policy), Stream.runHead);
      expect(updated).toMatchObject({
        value: { providerModelPreferences: { [codex]: { hiddenModels: ["sol", "proxy", "new"] } } },
      });
      expect(refreshed[0]?.workspaceSnapshots?.[0]?.models).toEqual([row("astra"), row("new")]);
      expect(refreshed[0]?.updateRequiredModels).toEqual([notice("astra")]);
      let scanned: ServerProvider = { ...provider, workspaceSnapshots: [snapshot] };
      for (let index = 2; index <= 17; index++) {
        scanned = upsertProviderWorkspaceSnapshot(scanned, "/repo-" + index, {
          ...provider,
          workspaceModels: [row("astra")],
        });
        const [presented] = yield* picker.publish([scanned]);
        if (index < 17) expect(presented?.workspaceRescannedAt).toBeUndefined();
        else {
          expect(presented?.workspaceRescannedAt).toBeDefined();
          const repeat = picker.config({ currentSettings: policy, currentProviders: [scanned] });
          expect(repeat.currentProviders[0]?.workspaceRescannedAt).toBe(
            presented?.workspaceRescannedAt,
          );
          expect(repeat.currentSettings.providerModelPreferences?.[codex]?.hiddenModels).toEqual([
            "sol",
            "proxy",
          ]);
        }
      }
    }),
);
