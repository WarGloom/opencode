import { describe, expect } from "bun:test"
import assert from "node:assert/strict"
import { Context, Effect, Layer, Scope } from "effect"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Database } from "@opencode/core/database/database"
import { Bus } from "@opencode/core/bus"
import { Form } from "@opencode/core/form"
import { Instance } from "@opencode/core/instance/service"
import { Location } from "@opencode/core/location"
import { KV } from "@opencode/core/kv"
import { PluginHost } from "@opencode/core/plugin/host"
import { Project } from "@opencode/core/project"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionModelTransport } from "@opencode/core/session/model-transport"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionStore } from "@opencode/core/session/store"
import { SessionEnvironment } from "@opencode/core/session/environment"
import { LocationServiceMap } from "@opencode/core/location-services"
import { testEffect } from "./lib/effect"
import { globalProjectNode } from "./lib/project"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"

const closed: Session.ID[] = []
const transportScopes = new Set<Scope.Scope>()
const transport = Layer.effect(
  SessionModelTransport.Service,
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    transportScopes.add(scope)
    yield* Effect.addFinalizer(() => Effect.sync(() => transportScopes.delete(scope)))
    return SessionModelTransport.Service.of({
      context: () => Context.empty(),
      close: (sessionID) => Effect.sync(() => closed.push(sessionID)),
      closeAll: Effect.void,
    })
  }),
)
const it = testEffect(
  AppNodeBuilder.build(
    LayerNode.group([
      Database.node,
      KV.node,
      Bus.node,
      SessionProjector.node,
      SessionStore.node,
      SessionEnvironment.node,
      Session.node,
      Instance.node,
      LocationServiceMap.node,
    ]),
    [
      Project.node.replace(globalProjectNode),
      SessionExecution.node.replace(SessionExecution.noopLayer),
      SessionModelTransport.node.replace(transport),
      offlineModels,
    ],
  ),
)

describe("Session.remove", () => {
  it.effect("removes a session and its children", () =>
    Effect.gen(function* () {
      const temporary = yield* tmpdirScoped()
      const location = Location.Ref.make({ directory: AbsolutePath.make(temporary.path) })
      const session = yield* Session.Service
      const parent = yield* session.create({ location })
      const child = yield* session.create({ parentID: parent.id })
      yield* session.environment({ sessionID: parent.id, variables: { SESSION_ENV: "parent" } })
      yield* session.environment({ sessionID: child.id, variables: { SESSION_ENV: "child" } })
      const locations = yield* LocationServiceMap.Service
      yield* Effect.acquireRelease(locations.contextEffect(location), () => locations.invalidate(location))
      closed.length = 0

      yield* session.remove(parent.id)

      expect((yield* session.list()).data).toEqual([])
      expect(closed).toEqual([parent.id, child.id])
      const environments = yield* SessionEnvironment.Service
      expect(yield* environments.get(parent.id)).toBeUndefined()
      expect(yield* environments.get(child.id)).toBeUndefined()
      expect(yield* Effect.result(session.get(parent.id))).toMatchObject({ _tag: "Failure" })
      expect(yield* Effect.result(session.get(child.id))).toMatchObject({ _tag: "Failure" })
    }),
  )

  it.live("removes unloaded sessions and children without initializing an instance", () =>
    Effect.gen(function* () {
      const temporary = yield* tmpdirScoped()
      const sessions = yield* Session.Service
      const locations = yield* LocationServiceMap.Service
      const parent = yield* sessions.create({
        location: Location.Ref.make({ directory: AbsolutePath.make(temporary.path) }),
      })
      const child = yield* sessions.create({ parentID: parent.id })
      closed.length = 0
      expect(yield* locations.keys).toEqual([])

      yield* sessions.remove(parent.id)

      expect(closed).toEqual([parent.id, child.id])
      expect(transportScopes.size).toBe(1)
      expect(yield* locations.keys).toEqual([])
      expect((yield* sessions.list()).data).toEqual([])
    }),
  )

  it.live("removes only the archived tasks of deleted sessions in a closed Location", () =>
    Effect.gen(function* () {
      const temporary = yield* tmpdirScoped()
      const sessions = yield* Session.Service
      const locations = yield* LocationServiceMap.Service
      const location = Location.Ref.make({ directory: AbsolutePath.make(temporary.path) })
      const parent = yield* sessions.create({ location })
      const direct = yield* sessions.create({ parentID: parent.id })
      const descendant = yield* sessions.create({ parentID: parent.id })
      const otherParent = yield* sessions.create({ location })
      const retained = yield* sessions.create({ parentID: otherParent.id })
      const kv = yield* KV.Service
      const storage = PluginHost.storage(kv, "oh-my-openagent")
      const otherPlugin = PluginHost.storage(kv, "other-plugin")
      const archive = (id: Session.ID) => `background-task-archive/${temporary.path}/${id}`
      for (const child of [direct, descendant, retained]) {
        yield* storage.set(archive(child.id), { sessionId: child.id })
      }
      yield* otherPlugin.set(archive(descendant.id), { sessionId: descendant.id })

      yield* sessions.remove(direct.id)
      expect(yield* storage.get(archive(direct.id))).toBeUndefined()
      yield* sessions.remove(parent.id)
      expect(yield* storage.get(archive(descendant.id))).toBeUndefined()
      expect(yield* storage.get(archive(retained.id))).toEqual({ sessionId: retained.id })
      expect(yield* otherPlugin.get(archive(descendant.id))).toEqual({ sessionId: descendant.id })
      expect(yield* locations.keys).toEqual([])

      // A completion or a startup migration can try to archive after deletion.
      const pending = `background-task/${temporary.path}/${descendant.id}`
      const value = { sessionId: descendant.id }
      yield* storage.set(pending, value)
      assert(storage.move)
      yield* storage.move({ from: pending, to: archive(descendant.id), expected: value })
      expect(yield* storage.get(pending)).toBeUndefined()
      expect(yield* storage.get(archive(descendant.id))).toBeUndefined()
    }),
  )

  it.effect("clears the pending forms a removed session owned", () =>
    Effect.gen(function* () {
      const temporary = yield* tmpdirScoped()
      const location = Location.Ref.make({ directory: AbsolutePath.make(temporary.path) })
      const session = yield* Session.Service
      const parent = yield* session.create({ location })
      const locations = yield* LocationServiceMap.Service
      const context = yield* Effect.acquireRelease(locations.contextEffect(location), () =>
        locations.invalidate(location),
      )
      const forms = Context.get(context, Form.Service)
      const form = yield* forms.create({
        sessionID: parent.id,
        title: "Answer before deletion",
        fields: [{ key: "answer", type: "string" }],
      })
      expect((yield* forms.list({ sessionID: parent.id })).map((item) => item.id)).toEqual([form.id])

      yield* session.remove(parent.id)

      expect(yield* forms.list({ sessionID: parent.id })).toEqual([])
    }),
  )

  it.effect("fails when the session does not exist", () =>
    Effect.gen(function* () {
      const session = yield* Session.Service
      const sessionID = Session.ID.make("ses_missing")

      expect(yield* Effect.result(session.remove(sessionID))).toMatchObject({
        _tag: "Failure",
        failure: { _tag: "Session.NotFoundError", sessionID },
      })
    }),
  )

  it.effect("returns NotFoundError instead of a foreign-key defect when prompt races remove", () =>
    Effect.gen(function* () {
      const temporary = yield* tmpdirScoped()
      const location = Location.Ref.make({ directory: AbsolutePath.make(temporary.path) })
      const sessions = yield* Session.Service
      for (let i = 0; i < 10; i += 1) {
        const created = yield* sessions.create({ location })
        const [removeRes, promptRes] = yield* Effect.all(
          [
            Effect.result(sessions.remove(created.id)),
            Effect.result(sessions.prompt({ sessionID: created.id, text: `race-${i}`, resume: false })),
          ],
          { concurrency: "unbounded" },
        )
        expect(removeRes._tag).toBe("Success")
        if (promptRes._tag === "Failure") {
          expect(promptRes.failure._tag).toBe("Session.NotFoundError")
        }
      }
    }),
  )
})
