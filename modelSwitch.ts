// starter-slice1/extensions/xh-resilience/modelSwitch.ts
// Which model an automatic resume runs on when waiting does not help: the current one if the session already left the
// model that failed, otherwise the backup model the user named. The session stays on the backup model afterwards.

import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";

/** Leaves room for the answer: a model whose window the conversation already fills cannot take over. */
const MAX_WINDOW_SHARE = 0.8;

/**
 * Returns the "provider/model" to go on with, or "" when there is none. `failed` is the model that gave the error.
 */
export async function leaveFailedModel(pi: ExtensionAPI, ctx: ExtensionContext | undefined, failed: string, backup: string): Promise<string> {
  const current = ctx?.model ? `${ctx.model.provider}/${ctx.model.id}` : "";
  if (ctx === undefined || current === "" || failed === "") return "";
  if (current !== failed) return current;
  if (backup === "" || backup === current) return "";
  const slash = backup.indexOf("/");
  const model = slash > 0 ? ctx.modelRegistry.find(backup.slice(0, slash), backup.slice(slash + 1)) : undefined;
  if (model === undefined) return "";
  if (model.contextWindow > 0 && (ctx.getContextUsage()?.tokens ?? 0) > model.contextWindow * MAX_WINDOW_SHARE) return "";
  return (await pi.setModel(model)) ? backup : "";
}
