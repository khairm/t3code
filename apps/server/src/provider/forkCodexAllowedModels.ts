// fork:codex-allowed-models Codex chat runs may only use models on their policy-locked instance's allowedModels list.
import type { ManagedPolicySummary } from "@t3tools/contracts/managedPolicy";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import type { ServerSettings } from "@t3tools/contracts/settings";

const refuse = (signal: string, title: string, message: string) => ({
  signal,
  title,
  error: new Error(message),
  message,
});

export const isCodexThread = (
  providerThread: Pick<OrchestrationV2ProviderThread, "driver" | "nativeThreadRef">,
): boolean => (providerThread.nativeThreadRef?.driver ?? providerThread.driver) === "codex";

export const codexModelRefusal = (
  settings: Pick<ServerSettings, "providerInstances">,
  managedPolicy: Pick<ManagedPolicySummary, "lockedSettings"> | undefined,
  { instanceId, model }: Pick<ModelSelection, "instanceId" | "model">,
) => {
  const locked = managedPolicy?.lockedSettings ?? [];
  if (
    !locked.some(
      (path) => path === "providerInstances" || path === `providerInstances.${instanceId}`,
    )
  ) {
    return refuse(
      "codex-allowed-models-unlocked",
      "Allowed models list missing",
      `${instanceId} is not locked by the T3 managed policy, so no Codex model can run on it.`,
    );
  }
  const config = settings.providerInstances[instanceId]?.config as
    | { readonly allowedModels?: unknown }
    | undefined;
  const allowed = config?.allowedModels;
  if (!Array.isArray(allowed) || !allowed.every((entry) => typeof entry === "string")) {
    return refuse(
      "codex-allowed-models-missing",
      "Allowed models list missing",
      `T3 has no valid allowedModels list for ${instanceId}, so no Codex model can run. Check the T3 managed policy.`,
    );
  }
  if (allowed.includes(model)) return undefined;
  return {
    ...refuse(
      "codex-model-not-allowed",
      "Model not allowed",
      `${model} is not allowed. Pick another model. Allowed: ${allowed.join(", ") || "none"}.`,
    ),
    // Queued messages go on; without a usable list every model is refused, so they are held.
    class: "validation_error" as const,
  };
};
