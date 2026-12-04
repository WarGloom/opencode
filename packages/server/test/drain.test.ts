import { expect } from "bun:test"
import { App } from "@opencode/core/app"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { ModelsDev } from "@opencode/core/models-dev"
import { Session } from "@opencode/core/session"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { Agent } from "@opencode/schema/agent"
import { Location } from "@opencode/schema/location"
import { AbsolutePath } from "@opencode/schema/schema"
import { Global } from "@opencode/util/global"
import { Context, Effect, Fiber, Layer } from "effect"
import { HttpEffect, HttpRouter, HttpServer } from "effect/http"
import { AI } from "../../ai/src/effect"
import { LanguageModel } from "../../ai/src/effect"
import { OpenAIChat } from "../../ai/src/protocols/openai-chat"
import { TestAI, TestLLM } from "../../ai/src/testing"
import { tempGlobalLayer } from "../../core/test/fixture/global"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { createEmbeddedRoutes } from "../src/routes"

it.live(
  "POST /api/drain reports the runner's step in flight until it finishes",
  () =>
    Effect.gen(function* () {
      const directory = yield* tmpdirScoped()
      const location = Location.Ref.make({ directory: AbsolutePath.make(directory.path) })
      const llm = yield* TestLLM.Test.pipe(Effect.provide(TestLLM.testLayer()))
      const model = SessionRunnerModel.resolved(
        LanguageModel.make({ id: "drain-model", provider: "test", api: OpenAIChat.api.with({ baseURL: "https://api.openai.com/v1", metadataKey: "openai" }) }),
        {
          capabilities: { tools: true, input: ["text"], output: ["text"] },
          cost: [],
          limit: { context: 200_000, output: 8_192 },
        },
      )
      const replacements: LayerNode.Replacements = [
        Global.node.replace(tempGlobalLayer),
        Database.node.replace(Database.node),
        Bus.node.replace(Bus.node),
        App.node.replace(App.node),
        ModelsDev.node.replace(ModelsDev.configured({ fetch: false })),
        Watcher.node.replace(Watcher.configured({ enabled: false })),
        LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.make(AI.Service, TestAI.make(llm)))),
        SessionRunnerModel.node.replace(
          Layer.succeed(SessionRunnerModel.Service, {
            select: (session) => Effect.fail(new SessionRunnerModel.ModelNotSelectedError({ sessionID: session.id })),
            resolve: () => Effect.succeed(model),
          }),
        ),
      ]
      const context = yield* Layer.build(
        createEmbeddedRoutes({}, replacements).pipe(Layer.provide(HttpServer.layerServices)),
      )
      const sessions = Context.get(context, Session.Service)
      const handler = Context.get(context, HttpRouter.HttpRouter)
        .asHttpEffect()
        .pipe(HttpEffect.toWebHandlerWith(context))
      const drain = (body: { readonly timeout: number; readonly id?: string }) =>
        Effect.promise(async () => {
          const response = await handler(
            new Request("http://opencode.local/api/drain", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }),
          )
          return { status: response.status, body: await response.json() }
        })

      const sessionID = Session.ID.make("ses_drain_route")
      yield* sessions.create({ id: sessionID, title: "drain", agent: Agent.ID.make("build"), model: model.ref, location })
      yield* sessions.prompt({ sessionID, text: "answer slowly", resume: false })
      const gate = yield* llm.gate()
      yield* llm.push(TestLLM.text("Answered", "text-drain-route"))
      const run = yield* sessions.resume(sessionID).pipe(Effect.forkChild)
      yield* gate.started

      // The model response is still streaming, so a one-second drain expires and names it.
      const expired = yield* drain({ timeout: 1 })
      expect(expired.status).toBe(200)
      expect(expired.body).toMatchObject({ state: "expired", inFlight: [{ sessionID, phase: "streaming" }] })

      yield* gate.release
      yield* Fiber.join(run)
      expect(yield* drain({ timeout: 600 })).toMatchObject({ status: 200, body: { state: "drained", inFlight: [] } })
      expect(yield* llm.requests()).toHaveLength(1)
    }),
  15_000,
)
