// fork:codex-allowed-models
import { expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts";

import { codexModelRefusal } from "./forkCodexAllowedModels.ts";

const instanceId = ProviderInstanceId.make("codex_mk");
const settingsWith = (config: unknown) => ({
  providerInstances: { [instanceId]: { driver: ProviderDriverKind.make("codex"), config } },
});
const allowList = settingsWith({ allowedModels: ["gpt-6.3-astra"] });
const lockedPolicy = { lockedSettings: [`providerInstances.${instanceId}`] };
const pick = (model: string) => ({ instanceId, model });

it("allows a model on the locked instance's list", () => {
  expect(codexModelRefusal(allowList, lockedPolicy, pick("gpt-6.3-astra"))).toBeUndefined();
});

it("refuses a model not on the locked instance's list", () => {
  const refusal = codexModelRefusal(allowList, lockedPolicy, pick("gpt-6.2-sol"));
  expect(refusal?.title).toBe("Model not allowed");
  expect(refusal?.message).toBe(
    "gpt-6.2-sol is not allowed. Pick another model. Allowed: gpt-6.3-astra.",
  );
});

it("refuses every model when the locked instance has no list", () => {
  const refusal = codexModelRefusal(settingsWith({}), lockedPolicy, pick("gpt-6.3-astra"));
  expect(refusal?.signal).toBe("codex-allowed-models-missing");
});

it("refuses an instance the policy does not lock, even with its own list", () => {
  const otherPolicy = { lockedSettings: ["providerInstances.other"] };
  const refusal = codexModelRefusal(allowList, otherPolicy, pick("gpt-6.3-astra"));
  expect(refusal?.signal).toBe("codex-allowed-models-unlocked");
});
