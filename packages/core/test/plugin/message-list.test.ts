import { expect } from "bun:test"
import { Bus } from "@opencode/core/bus"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
import { PluginPromise } from "@opencode/core/plugin/promise"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { Effect } from "effect"
import { testEffect } from "../lib/effect"
import { PluginTestLayer } from "./fixture"

const it = testEffect(PluginTestLayer)
const model = (id: string) => Model.Ref.make({ id: Model.ID.make(id), providerID: Provider.ID.make("test") })

it.live("Promise plugins page model switches that a completed compaction cut from the context", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const bus = yield* Bus.Service
    const context = yield* PluginHost.make(plugins, "test")
    const session = yield* context.session.create({ model: model("first") })
    yield* sessions.switchModel({ sessionID: session.id, model: model("second") })
    yield* sessions.switchModel({ sessionID: session.id, model: model("third") })
    yield* bus.publish(SessionEvent.Compaction.Started, { sessionID: session.id, reason: "auto" })
    yield* bus.publish(SessionEvent.Compaction.Ended, { sessionID: session.id, reason: "auto", text: "summary" })

    yield* PluginPromise.fromPromise({
      id: "test.message-list",
      async setup(ctx) {
        const compacted = await ctx.session.context({ sessionID: session.id })
        expect(compacted[0]).toMatchObject({ type: "compaction", status: "completed" })
        expect(compacted.map((message) => message.type)).not.toContain("model-switched")

        const query = { sessionID: session.id, type: "model-switched" as const, limit: 1 }
        const first = await ctx.message.list({ ...query, order: "asc" })
        const second = await ctx.message.list({ ...query, cursor: first.cursor.next ?? undefined })
        const end = await ctx.message.list({ ...query, cursor: second.cursor.next ?? undefined })
        expect([...first.data, ...second.data, ...end.data]).toMatchObject([
          { type: "model-switched", previous: model("first"), model: model("second") },
          { type: "model-switched", previous: model("second"), model: model("third") },
        ])
        await expect(ctx.message.list({ ...query, cursor: "invalid" })).rejects.toThrow()
      },
    }).effect(context)
  }),
)
