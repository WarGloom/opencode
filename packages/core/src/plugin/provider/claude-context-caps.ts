import { define } from "@opencode/plugin/effect/plugin"
import { Effect } from "effect"
import { SessionCompaction } from "../../session/compaction.js"
import type { PluginInternal } from "../internal.js"

// Preserve the full 1M Claude window for the separate idle and automatic compaction thresholds.
const context = 432_000

export const ClaudeContextCapsPlugin = define({
  id: "opencode.provider.claude-context-caps",
  effect: Effect.fn(function* (ctx) {
    yield* ctx.model.transform((models) => {
      for (const item of models.provider.list())
        for (const model of item.models.values()) {
          if (!model.family?.startsWith("claude") || SessionCompaction.inputWindow(model.limit) <= context) continue
          if (SessionCompaction.isMillionTokenClaude(model)) continue
          // Mutate via get() instead of list() or update() so untouched models across active providers stay uncloned
          // and models removed by earlier transforms are not recreated as default stubs.
          const draft = models.get(item.provider.id, model.id)
          if (!draft) continue
          draft.limit = { ...draft.limit, context }
        }
    })
  }),
} satisfies PluginInternal.InternalPlugin)
