import { describe, expect, test } from "bun:test"
import fs from "fs/promises"
import path from "path"
import { DateTime, Effect, Layer } from "effect"
import { SystemPart } from "@opencode/ai/effect"
import { ChatCompletions } from "@opencode/ai/apis"
import { languageModel } from "../../ai/test/lib/model"
import { Agent } from "@opencode/core/agent"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Config } from "@opencode/core/config"
import { Flag } from "@opencode/core/flag"
import { Database } from "@opencode/core/database/database"
import { Bus } from "@opencode/core/bus"
import { FSUtil } from "@opencode/util/fs-util"
import { Global } from "@opencode/util/global"
import { Image } from "@opencode/core/image"
import { Location } from "@opencode/core/location"
import { FileAccess } from "@opencode/core/file-access"
import { InstructionDiscovery } from "@opencode/core/instruction-discovery"
import { Environment } from "@opencode/core/environment/index"
import { Machines } from "@opencode/core/machine/machines"
import { Model } from "@opencode/core/model"
import { AbsolutePath } from "@opencode/core/schema"
import { Workspace } from "@opencode/core/workspace"
import { Permission } from "@opencode/core/permission"
import { Project } from "@opencode/core/project"
import { Provider } from "@opencode/core/provider"
import { ReadTool } from "@opencode/core/tool/plugin/read"
import { ReadToolFileSystem } from "@opencode/core/tool/read-filesystem"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionHistory } from "@opencode/core/session/history"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionInstructions } from "@opencode/core/session/instructions"
import { InstructionState } from "@opencode/core/session/instruction-state"
import { Instructions } from "@opencode/core/instructions/index"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { SessionModelRequest } from "@opencode/core/session/model-request"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionStore } from "@opencode/core/session/store"
import { Session } from "@opencode/core/session"
import { Skill } from "@opencode/core/skill"
import { toLLMMessages } from "@opencode/core/session/runner/to-llm-message"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Tool } from "@opencode/core/tool"
import { location, tempLocationLayer } from "./fixture/location"
import { makeWorker } from "./fixture/machine-worker"
import { promptLocationNode } from "./fixture/prompt-location"
import { tmpdirScoped, withTempDir } from "./fixture/tmpdir"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"
import { globalProjectNode } from "./lib/project"
import { executeTool, registerToolPlugin } from "./lib/tool"

const readToolNode = makeLocationNode({
  name: "test/read-tool-plugin",
  layer: Layer.effectDiscard(registerToolPlugin(ReadTool.Plugin)),
  deps: [
    Tool.node,
    FileAccess.node,
    Image.node,
    Permission.node,
    SessionInstructions.node,
    InstructionDiscovery.node,
    Skill.node,
    FSUtil.node,
    Environment.node,
    Location.node,
    Config.node,
    Flag.node,
  ],
})

const permission = permissionLayer({ assert: () => Effect.void })
const config = Config.testLayer()
const imageLayer = AppNodeBuilder.build(Image.node, [Config.node.replace(config)])

const makeTestLayer = (
  options?: InstructionDiscovery.Options,
  permissions = permission,
  discovery = AppNodeBuilder.build(InstructionDiscovery.configured(options)),
) =>
  AppNodeBuilder.build(
    LayerNode.group([
      Database.node,
      Bus.node,
      SessionProjector.node,
      SessionStore.node,
      Session.node,
      SessionInbox.node,
      Location.node,
      FSUtil.node,
      FileAccess.node,
      Environment.node,
      readToolNode,
      Tool.node,
      PluginHooks.node,
      SessionInstructions.node,
      SessionModelRequest.node,
      Machines.node,
      InstructionDiscovery.node,
      Skill.node,
      Global.node,
      Image.node,
    ]),
    [
      Project.node.replace(globalProjectNode),
      SessionExecution.node.replace(SessionExecution.noopLayer),
      Location.node.replace(tempLocationLayer),
      Permission.node.replace(permissions),
      Config.node.replace(config),
      Image.node.replace(imageLayer),
      InstructionDiscovery.node.replace(discovery),
      LocationServiceMap.node.replace(promptLocationNode),
      Flag.node.replace(Flag.testLayer([], { overrides: "machines" })),
    ],
  )

const it = testEffect(makeTestLayer())
const bytes = (value: string) => new TextEncoder().encode(value)

const identity = {
  agent: Agent.ID.make("build"),
  messageID: SessionMessage.ID.make("msg_nearby"),
}
const readCall = (
  sessionID: Session.ID,
  id: string,
  readPath: string,
  page: ReadToolFileSystem.PageInput = {},
): Parameters<Tool.Snapshot["execute"]>[0] => ({
  sessionID,
  ...identity,
  call: { type: "tool-call", id, name: "read", input: { path: readPath, ...page } },
})

const writeAgents = (file: string, content: string) => Effect.promise(() => fs.writeFile(file, content))
const mkdir = (dir: string) => Effect.promise(() => fs.mkdir(dir, { recursive: true }))

// The instruction ledger reads only synthetic rows; they must match what full history shows the model.
const synthetics = (sessionID: Session.ID) =>
  Effect.gen(function* () {
    const store = yield* SessionStore.Service
    const { db } = yield* Database.Service
    const visible = (yield* store.context(sessionID)).filter((message) => message.type === "synthetic")
    expect(yield* SessionHistory.synthetics(db, sessionID)).toEqual(visible)
    return visible
  })

// Seed a prior synthetic message with an instruction dedup ledger, simulating a prior turn
// after the Location layer was reopened (in-memory set empty).
const seedSynthetic = (sessionID: Session.ID, paths: string[]) =>
  Effect.gen(function* () {
    const bus = yield* Bus.Service
    yield* bus.publish(SessionEvent.Synthetic, {
      sessionID,
      text: `Instructions from: ${paths[0]}\nprior`,
      description: `Loaded ${paths[0]}`,
      metadata: { instruction: { paths } },
    })
  })

const legacyDiscovery = (sessionID: Session.ID, text: string, paths: string[]) =>
  Effect.gen(function* () {
    const bus = yield* Bus.Service
    yield* bus.publish(SessionEvent.Synthetic, {
      sessionID,
      text,
      description: `Loaded ${paths.join(", ")}`,
      metadata: { instruction: { paths } },
    })
  })

const compact = (sessionID: Session.ID, keepID?: SessionMessage.ID) =>
  Effect.gen(function* () {
    const bus = yield* Bus.Service
    yield* bus.publish(SessionEvent.Compaction.Started, { sessionID, reason: "auto" })
    yield* bus.publish(
      SessionEvent.Compaction.Ended,
      { sessionID, reason: "auto", text: "summary" },
      keepID === undefined ? undefined : { metadata: { keepID } },
    )
  })

const prepared = (sessionID: Session.ID, permissions: Permission.Ruleset = []) =>
  Effect.gen(function* () {
    const instructions = yield* SessionInstructions.Service
    const request = yield* SessionModelRequest.Service
    const store = yield* SessionStore.Service
    const bus = yield* Bus.Service
    const { db } = yield* Database.Service
    const sources = yield* instructions.source({ sessionID, policy: Permission.Policy.fromRules(permissions) })
    yield* InstructionState.prepare(db, bus, sources, sessionID)
    const model = SessionRunnerModel.resolved(
      languageModel({ id: "retention-fake", provider: "fake", api: ChatCompletions.with({ baseURL: "https://api.openai.com/v1", metadataKey: "openai" }) }),
      {
        capabilities: { tools: true, input: ["text"], output: ["text"] },
        cost: [],
        limit: { context: 200_000, output: 32_000 },
      },
    )
    const history = yield* SessionHistory.entriesForRunner(db, sessionID, sources, { ref: model.ref })
    const session = yield* store.get(sessionID)
    if (!session) return yield* Effect.die(new Error("Missing test Session"))
    return yield* request.primary({
      session,
      agent: identity.agent,
      model,
      system: history.initial.map((entry) => SystemPart.make(entry.text)),
      messages: toLLMMessages(
        history.entries.map((entry) => entry.message),
        model.ref,
      ),
    })
  })

for (const policy of [
  { options: { project: false }, filename: "AGENTS.md", retained: false },
  { options: { claude: false }, filename: "CLAUDE.md", retained: false },
  { options: { claude: false }, filename: "AGENTS.md", retained: true },
]) {
  testEffect(makeTestLayer(policy.options)).live(
    `respects ${JSON.stringify(policy.options)} for complete ${policy.filename} reads`,
    () =>
      Effect.gen(function* () {
        const location = yield* Location.Service
        const session = yield* Session.Service
        const registry = yield* Tool.Service
        const file = path.join(location.directory, policy.filename)
        yield* writeAgents(file, "policy-marker")
        const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
        yield* executeTool(registry, readCall(sessionID, "policy-read", file))
        expect(yield* synthetics(sessionID)).toHaveLength(policy.retained ? 1 : 0)
        expect(JSON.stringify((yield* prepared(sessionID)).request).includes("policy-marker")).toBe(policy.retained)
      }),
  )
}

testEffect(makeTestLayer()).live("enables Claude retention when the compatibility gate is omitted", () =>
  Effect.gen(function* () {
    const location = yield* Location.Service
    const session = yield* Session.Service
    const registry = yield* Tool.Service
    const file = path.join(location.directory, "CLAUDE.md")
    yield* writeAgents(file, "omitted-claude-gate-marker")
    const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
    yield* executeTool(registry, readCall(sessionID, "omitted-gate", file))
    expect(yield* synthetics(sessionID)).toHaveLength(1)
    expect(JSON.stringify((yield* prepared(sessionID)).request)).toContain("omitted-claude-gate-marker")
  }),
)

testEffect(
  makeTestLayer(
    undefined,
    permissionLayer({
      assert: () =>
        Effect.fail(new Permission.BlockedError({ rules: [], permission: "read", resources: ["CLAUDE.md"] })),
    }),
  ),
).live("does not retain a denied complete instruction read", () =>
  Effect.gen(function* () {
    const location = yield* Location.Service
    const session = yield* Session.Service
    const registry = yield* Tool.Service
    yield* writeAgents(path.join(location.directory, "CLAUDE.md"), "denied-read-marker")
    const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
    expect((yield* executeTool(registry, readCall(sessionID, "deny-read", "CLAUDE.md"))).status).toBe("error")
    expect(yield* synthetics(sessionID)).toEqual([])
  }),
)

describe("SessionInstructions", () => {
  for (const page of [{}, { limit: 2000 }, { offset: 1 }] satisfies ReadToolFileSystem.PageInput[]) {
    it.live(
      `retains complete recognized reads once across parallel calls and compaction ${page.offset === 1 ? "with explicit offset 1" : page.limit === undefined ? "without pagination" : "with explicit limit 2000"}`,
      () =>
        Effect.gen(function* () {
          const location = yield* Location.Service
          const session = yield* Session.Service
          const registry = yield* Tool.Service
          const bus = yield* Bus.Service
          const { db } = yield* Database.Service
          const file = path.resolve(location.directory, "sub", "CLAUDE.md")
          yield* mkdir(path.dirname(file))
          yield* writeAgents(file, "retained-body-v1\r\nadditional-rule\r\n")
          const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) }))
            .id
          yield* prepared(sessionID)

          const attribution = { sessionID, assistantMessageID: identity.messageID }
          yield* bus.publish(SessionEvent.Step.Started, {
            ...attribution,
            agent: identity.agent,
            model: Model.Ref.make({ id: Model.ID.make("retention-fake"), providerID: Provider.ID.make("fake") }),
            started: 0,
          })
          yield* bus.publish(SessionEvent.Tool.Input.Started, { ...attribution, id: "retained-a", name: "read" })
          yield* bus.publish(SessionEvent.Tool.Called, {
            ...attribution,
            id: "retained-a",
            input: { path: file, ...page },
            executed: true,
          })
          const results = yield* Effect.all(
            [
              executeTool(registry, readCall(sessionID, "retained-a", file, page)),
              executeTool(registry, readCall(sessionID, "retained-b", file, page)),
            ],
            { concurrency: "unbounded" },
          )
          expect(results[0]?.output).toMatchObject({
            type: "text",
            offset: 1,
            content:
              page.offset === undefined && page.limit === undefined
                ? "retained-body-v1\r\nadditional-rule\r\n"
                : "retained-body-v1\nadditional-rule",
          })
          expect(results[0]?.metadata).toEqual({ truncated: false })
          const content = results[0]?.content
          const first = content?.[0]
          if (!content || !first) return yield* Effect.die(new Error("Missing native read body"))
          yield* bus.publish(SessionEvent.Tool.Success, {
            ...attribution,
            id: "retained-a",
            content: [first, ...content.slice(1)],
            executed: true,
          })

          const messages = yield* synthetics(sessionID)
          expect(messages.map((message) => message.metadata)).toEqual([
            { instruction: { paths: [file], retained: true } },
          ])
          expect(messages[0]?.text).not.toContain("retained-body-v1")
          const added = yield* prepared(sessionID)
          expect(JSON.stringify(added.request).match(/retained-body-v1/g)).toHaveLength(1)
          yield* bus.publish(SessionEvent.Compaction.Started, { sessionID, reason: "manual" })
          yield* bus.publish(SessionEvent.Compaction.Ended, { sessionID, reason: "manual", text: "summary" })
          expect(yield* synthetics(sessionID)).toHaveLength(0)
          expect(JSON.stringify(yield* SessionHistory.load(db, sessionID, "latest"))).not.toContain("retained-body-v1")
          const resumed = yield* prepared(sessionID)
          expect(resumed.request.system.map((part) => part.text).join("\n")).toContain("retained-body-v1")
          yield* executeTool(registry, readCall(sessionID, "retained-c", file, page))
          expect(yield* synthetics(sessionID)).toHaveLength(0)
        }),
    )
  }

  it.live("reloads edited retained files and removes deleted files from the next epoch", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const bus = yield* Bus.Service
      const file = path.join(location.directory, "CLAUDE.md")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      yield* writeAgents(file, "retention-old-marker")
      yield* executeTool(registry, readCall(sessionID, "adopt", file))
      yield* prepared(sessionID)
      yield* writeAgents(file, "retention-new-marker")
      const updated = yield* prepared(sessionID)
      expect(JSON.stringify(updated.request.messages)).toContain("retention-new-marker")
      yield* Effect.promise(() => fs.unlink(file))
      const removed = yield* prepared(sessionID)
      expect(JSON.stringify(removed.request.messages)).toContain(`The instructions from ${file} no longer apply.`)
      yield* bus.publish(SessionEvent.Compaction.Started, { sessionID, reason: "manual" })
      yield* bus.publish(SessionEvent.Compaction.Ended, { sessionID, reason: "manual", text: "summary" })
      expect(JSON.stringify((yield* prepared(sessionID)).request)).not.toContain("retention-new-marker")
    }),
  )

  it.live("isolates retained references between sessions and forks before adoption", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const file = path.join(location.directory, "CLAUDE.md")
      yield* writeAgents(file, "private-retained-marker")
      const parent = yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })
      const other = yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })
      const bus = yield* Bus.Service
      yield* bus.publish(SessionEvent.Synthetic, { sessionID: parent.id, text: "before retention" })
      const first = (yield* synthetics(parent.id))[0]
      if (!first) return yield* Effect.die(new Error("Missing fork boundary"))
      yield* executeTool(registry, readCall(parent.id, "adopt-private", file))
      yield* prepared(parent.id)
      const fork = yield* session.fork({ sessionID: parent.id, before: first.id })
      expect(JSON.stringify((yield* prepared(fork.id)).request)).not.toContain("private-retained-marker")
      expect(JSON.stringify((yield* prepared(other.id)).request)).not.toContain("private-retained-marker")
    }),
  )

  it.live("does not adopt partial, tail, clamped, unrecognized, external or ambient reads", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const discovery = yield* InstructionDiscovery.Service
      const file = path.join(location.directory, "CLAUDE.md")
      yield* writeAgents(file, "excluded-marker\nsecond-line\n")
      yield* writeAgents(path.join(location.directory, "notes.md"), "excluded-marker")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      for (const page of [{ offset: 1, limit: 1 }, { offset: 2 }, { offset: 9999 }, { offset: -1 }, { limit: 1 }]) {
        yield* executeTool(registry, readCall(sessionID, `partial-${JSON.stringify(page)}`, file, page))
      }
      yield* executeTool(registry, readCall(sessionID, "notes", "notes.md"))
      const external = yield* tmpdirScoped()
      const externalFile = path.join(external.path, "AGENTS.md")
      yield* writeAgents(externalFile, "external-marker")
      yield* executeTool(registry, readCall(sessionID, "external", externalFile))
      yield* writeAgents(file, "x".repeat(60_000))
      const paged = yield* executeTool(registry, readCall(sessionID, "large", file))
      expect(paged.output).toMatchObject({ type: "text", offset: 1, content: "" })
      expect(paged.metadata).toEqual({ truncated: true })
      yield* writeAgents(file, "excluded-marker")
      yield* discovery.transform((editor) =>
        editor.add(new InstructionDiscovery.File({ path: file, content: "excluded-marker" })),
      )
      yield* executeTool(registry, readCall(sessionID, "ambient", file))
      expect(yield* synthetics(sessionID)).toEqual([])
    }),
  )

  it.live("drops retained references after committed revert and current permission denial", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const bus = yield* Bus.Service
      const file = path.join(location.directory, "CLAUDE.md")
      yield* writeAgents(file, "reverted-retention-marker")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      yield* executeTool(registry, readCall(sessionID, "revert-adopt", file))
      const adopted = (yield* synthetics(sessionID))[0]
      if (!adopted) return yield* Effect.die(new Error("Missing retained reference"))
      yield* prepared(sessionID)
      const denied = yield* prepared(sessionID, [{ action: "read", resource: "CLAUDE.md", effect: "deny" }])
      expect(denied.request.system.map((part) => part.text).join("\n")).not.toContain("reverted-retention-marker")
      yield* bus.publish(SessionEvent.RevertEvent.Committed, { sessionID, to: adopted.id })
      expect(JSON.stringify((yield* prepared(sessionID)).request)).not.toContain("reverted-retention-marker")
    }),
  )

  it.live("does not retain instructions discovered through a symlink that leaves the Location", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const temporary = yield* tmpdirScoped()
      yield* writeAgents(path.join(temporary.path, "AGENTS.md"), "linked-tree-marker")
      yield* writeAgents(path.join(temporary.path, "notes.md"), "notes")
      yield* Effect.promise(() => fs.symlink(temporary.path, path.join(location.directory, "linked"), "dir"))
      const sessionID = (yield* session.create({
        location: Location.Ref.make({ directory: location.directory }),
      })).id

      expect((yield* executeTool(registry, readCall(sessionID, "linked", "linked/notes.md"))).status).toBe("completed")
      expect((yield* synthetics(sessionID)).map((message) => message.metadata)).toEqual([
        { instruction: { paths: [path.join(location.directory, "linked", "AGENTS.md")] } },
      ])
    }),
  )

  it.live("applies Location-relative read denies after adoption through a symlink alias", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const database = yield* Database.Service
      const bus = yield* Bus.Service
      const environment = yield* Environment.Service
      const image = yield* Image.Service
      const skills = yield* Skill.Service
      const temporary = yield* tmpdirScoped()
      const alias = path.join(temporary.path, "alias")
      const file = path.join(location.directory, "sub", "AGENTS.md")
      yield* mkdir(path.dirname(file))
      yield* writeAgents(file, "alias-retention-marker")
      yield* Effect.promise(() => fs.symlink(location.directory, alias, "dir"))
      const sessionID = (yield* session.create({
        location: Location.Ref.make({ directory: AbsolutePath.make(alias) }),
      })).id
      let reads = 0
      const aliased = AppNodeBuilder.build(LayerNode.group([readToolNode, SessionInstructions.node]), [
        Database.node.replace(Layer.succeed(Database.Service, database)),
        Bus.node.replace(Layer.succeed(Bus.Service, bus)),
        Tool.node.replace(Layer.succeed(Tool.Service, registry)),
        Location.node.replace(Layer.succeed(Location.Service, { ...location, directory: AbsolutePath.make(alias) })),
        Permission.node.replace(permission),
        Environment.node.replace(
          Layer.succeed(Environment.Service, {
            ...environment,
            files: {
              ...environment.files,
              read: (path, range) =>
                Effect.sync(() => {
                  reads++
                }).pipe(Effect.andThen(environment.files.read(path, range))),
            },
          }),
        ),
        Image.node.replace(Layer.succeed(Image.Service, image)),
        Skill.node.replace(Layer.succeed(Skill.Service, skills)),
      ])
      yield* Effect.gen(function* () {
        const instructions = yield* SessionInstructions.Service
        expect((yield* executeTool(registry, readCall(sessionID, "alias-adopt", "sub/AGENTS.md"))).status).toBe(
          "completed",
        )
        expect((yield* synthetics(sessionID)).map((message) => message.metadata)).toEqual([
          { instruction: { paths: [file], retained: true } },
        ])
        reads = 0
        const source = yield* instructions.source({
          sessionID,
          policy: Permission.Policy.fromRules([{ action: "read", resource: "sub/AGENTS.md", effect: "deny" }]),
        })
        expect(yield* Instructions.read(source)).toEqual([
          { key: Instructions.Key.make("core/session-instructions"), value: [] },
        ])
        expect(reads).toBe(0)
      }).pipe(Effect.provide(Layer.fresh(aliased)))
    }),
  )

  it.live("reloads the durable ledger in a destination Location without retaining the old project", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const database = yield* Database.Service
      const bus = yield* Bus.Service
      const file = path.join(location.directory, "CLAUDE.md")
      yield* writeAgents(file, "old-project-marker")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      yield* executeTool(registry, readCall(sessionID, "move-adopt", file))
      yield* prepared(sessionID)
      const destination = yield* tmpdirScoped()
      const destinationInstructions = AppNodeBuilder.build(SessionInstructions.node, [
        Database.node.replace(Layer.succeed(Database.Service, database)),
        Bus.node.replace(Layer.succeed(Bus.Service, bus)),
        Location.node.replace(Location.boundNode({ directory: AbsolutePath.make(destination.path) })),
      ])
      const moved = yield* prepared(sessionID).pipe(Effect.provide(Layer.fresh(destinationInstructions)))
      expect(JSON.stringify(moved.request)).not.toContain("old-project-marker")
      const reopened = AppNodeBuilder.build(SessionInstructions.node, [
        Database.node.replace(Layer.succeed(Database.Service, database)),
        Bus.node.replace(Layer.succeed(Bus.Service, bus)),
        Location.node.replace(Layer.succeed(Location.Service, location)),
      ])
      const restored = yield* prepared(sessionID).pipe(Effect.provide(Layer.fresh(reopened)))
      expect(JSON.stringify(restored.request.messages)).toContain("old-project-marker")
      yield* bus.publish(SessionEvent.Compaction.Started, { sessionID, reason: "manual" })
      yield* bus.publish(SessionEvent.Compaction.Ended, { sessionID, reason: "manual", text: "summary" })
      expect(JSON.stringify((yield* prepared(sessionID)).request)).toContain("old-project-marker")
    }),
  )

  it.live("preserves the prior source when fresh filesystem reads are temporarily unavailable", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const database = yield* Database.Service
      const bus = yield* Bus.Service
      const environment = yield* Environment.Service
      const file = path.join(location.directory, "CLAUDE.md")
      yield* writeAgents(file, "available-marker")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      yield* executeTool(registry, readCall(sessionID, "available-read", file))
      yield* prepared(sessionID)
      yield* writeAgents(file, "after-outage-marker")
      const unavailable = AppNodeBuilder.build(SessionInstructions.node, [
        Database.node.replace(Layer.succeed(Database.Service, database)),
        Bus.node.replace(Layer.succeed(Bus.Service, bus)),
        Location.node.replace(Layer.succeed(Location.Service, location)),
        Environment.node.replace(
          Layer.succeed(Environment.Service, {
            ...environment,
            files: {
              ...environment.files,
              read: (path) => Effect.fail(new Environment.Failed({ path, cause: new Error("temporary outage") })),
            },
          }),
        ),
      ])
      const during = yield* prepared(sessionID).pipe(Effect.provide(Layer.fresh(unavailable)))
      expect(JSON.stringify(during.request)).toContain("available-marker")
      expect(JSON.stringify(during.request)).not.toContain("after-outage-marker")
      const recovered = yield* prepared(sessionID)
      expect(JSON.stringify(recovered.request.messages)).toContain("after-outage-marker")
    }),
  )

  it.live("rechecks Claude compatibility after a retained path resolves to another file", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const database = yield* Database.Service
      const bus = yield* Bus.Service
      const filesystem = yield* FSUtil.Service
      const file = path.join(location.directory, "AGENTS.md")
      const target = path.join(location.directory, "CLAUDE.md")
      yield* writeAgents(file, "adopted-agent-marker")
      yield* writeAgents(target, "canonical-claude-marker")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      yield* executeTool(registry, readCall(sessionID, "canonical-adopt", file))
      yield* prepared(sessionID)
      const redirected = AppNodeBuilder.build(SessionInstructions.node, [
        Database.node.replace(Layer.succeed(Database.Service, database)),
        Bus.node.replace(Layer.succeed(Bus.Service, bus)),
        Location.node.replace(Layer.succeed(Location.Service, location)),
        InstructionDiscovery.node.replace(
          InstructionDiscovery.layer({ claude: false }).pipe(Layer.provide(Layer.succeed(Bus.Service, bus))),
        ),
        FSUtil.node.replace(
          Layer.succeed(FSUtil.Service, {
            ...filesystem,
            realPath: (path) => (path === file ? Effect.succeed(target) : filesystem.realPath(path)),
          }),
        ),
      ])
      const blocked = yield* prepared(sessionID).pipe(Effect.provide(Layer.fresh(redirected)))
      expect(JSON.stringify(blocked.request)).not.toContain("canonical-claude-marker")
      expect(JSON.stringify(blocked.request.messages)).toContain(`The instructions from ${file} no longer apply.`)
    }),
  )

  it.live("injects AGENTS.md files above a read, excludes the Location root, and dedups across reads", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const rootPath = path.resolve(dir, "AGENTS.md")
      const subPath = path.resolve(dir, "sub", "AGENTS.md")
      const deepPath = path.resolve(dir, "sub", "deep", "AGENTS.md")
      const otherPath = path.resolve(dir, "sub", "other", "AGENTS.md")
      yield* mkdir(path.dirname(deepPath))
      yield* mkdir(path.dirname(otherPath))
      yield* writeAgents(rootPath, "root-instructions")
      yield* writeAgents(subPath, "sub-instructions")
      yield* writeAgents(deepPath, "deep-instructions")
      yield* writeAgents(otherPath, "other-instructions\nmore rules")
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "deep", "file.txt"), "file content"))
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "other", "file2.txt"), "file content 2"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id

      // A read deep under sub/ discovers deep and sub AGENTS.md, walking up to but
      // excluding the Location root (already supplied by core initial instructions).
      yield* executeTool(registry, readCall(sessionID, "call-deep", "sub/deep/file.txt"))

      const firstInjected = yield* synthetics(sessionID)
      expect(firstInjected).toHaveLength(1)
      expect(firstInjected[0]!.text).toBe(
        `Instructions from: ${deepPath}\ndeep-instructions\n\nInstructions from: ${subPath}\nsub-instructions`,
      )
      expect(firstInjected[0]!.description).toBe(
        `Loaded ${path.relative(dir, deepPath)}, ${path.relative(dir, subPath)}`,
      )
      // The synthetic's metadata carries the durable dedup ledger.
      expect(firstInjected[0]!.metadata).toEqual({ instruction: { paths: [deepPath, subPath], retained: true } })
      expect(firstInjected[0]!.text).not.toContain("root-instructions")

      // Complete reads retain a reference; partial reads add no reference or body.
      const read = yield* executeTool(registry, readCall(sessionID, "call-direct", "sub/other/AGENTS.md"))
      expect(read.content?.[0]).toMatchObject({ type: "text", text: expect.stringContaining("more rules") })
      const partial = yield* executeTool(
        registry,
        readCall(sessionID, "call-partial", "sub/other/AGENTS.md", { limit: 1 }),
      )
      expect(partial.metadata).toEqual({ truncated: true })
      expect(yield* synthetics(sessionID)).toHaveLength(2)

      // A sibling read under sub/other discovers only the new AGENTS.md; sub is already
      // injected for this session so it is not re-emitted, and the root is still excluded.
      yield* executeTool(registry, readCall(sessionID, "call-other", "sub/other/file2.txt"))

      const secondInjected = yield* synthetics(sessionID)
      expect(secondInjected).toHaveLength(2)
      expect(secondInjected[1]!.text).not.toContain("more rules")
      expect(secondInjected[1]!.description).toBe(`Retained ${path.relative(dir, otherPath)}`)
      expect(secondInjected[1]!.metadata).toEqual({ instruction: { paths: [otherPath], retained: true } })
      expect(secondInjected.some((message) => message.text.includes("root-instructions"))).toBe(false)
    }),
  )

  it.live("falls back to CLAUDE.md above a read where a directory has no AGENTS.md", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const subAgents = path.resolve(dir, "sub", "AGENTS.md")
      const deepClaude = path.resolve(dir, "sub", "deep", "CLAUDE.md")
      yield* mkdir(path.resolve(dir, "sub", "deep"))
      yield* writeAgents(subAgents, "sub-agents")
      yield* writeAgents(path.resolve(dir, "sub", "CLAUDE.md"), "sub-claude")
      yield* writeAgents(deepClaude, "deep-claude")
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "deep", "file.txt"), "content"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id
      yield* executeTool(registry, readCall(sessionID, "call-deep", "sub/deep/file.txt"))

      const injected = yield* synthetics(sessionID)
      expect(injected).toHaveLength(1)
      expect(injected[0]!.text).toBe(
        `Instructions from: ${deepClaude}\ndeep-claude\n\nInstructions from: ${subAgents}\nsub-agents`,
      )
    }),
  )

  it.live("injects a newly created AGENTS.md in a directory where CLAUDE.md was previously injected", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const subClaude = path.resolve(dir, "sub", "CLAUDE.md")
      const subAgents = path.resolve(dir, "sub", "AGENTS.md")
      yield* mkdir(path.resolve(dir, "sub"))
      yield* writeAgents(subClaude, "sub-claude")
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "a.txt"), "a"))
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "b.txt"), "b"))
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "c.txt"), "c"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id

      yield* executeTool(registry, readCall(sessionID, "call-claude", "sub/a.txt"))
      const first = yield* synthetics(sessionID)
      expect(first).toHaveLength(1)
      expect(first[0]!.text).toBe(`Instructions from: ${subClaude}\nsub-claude`)

      yield* writeAgents(subAgents, "sub-agents")
      yield* executeTool(registry, readCall(sessionID, "call-agents", "sub/b.txt"))
      const second = yield* synthetics(sessionID)
      expect(second).toHaveLength(2)
      expect(second[1]!.text).toBe(`Instructions from: ${subAgents}\nsub-agents`)
      expect(second[1]!.metadata).toEqual({ instruction: { paths: [subAgents], retained: true } })

      // Once AGENTS.md (index 0) is injected, later reads in sub/ skip probing cleanly.
      yield* executeTool(registry, readCall(sessionID, "call-again", "sub/c.txt"))
      expect(yield* synthetics(sessionID)).toHaveLength(2)
    }),
  )

  it.live("does not re-inject paths already recorded in durable session history", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const rootPath = path.resolve(dir, "AGENTS.md")
      const subPath = path.resolve(dir, "sub", "AGENTS.md")
      yield* mkdir(path.resolve(dir, "sub"))
      yield* writeAgents(rootPath, "root-instructions")
      yield* writeAgents(subPath, "sub-instructions")
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "file.txt"), "content"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id

      // Seed the durable history with a prior synthetic that already claims sub's AGENTS.md
      // via the instruction metadata ledger.
      yield* seedSynthetic(sessionID, [subPath])
      expect(yield* synthetics(sessionID)).toHaveLength(1)

      yield* executeTool(registry, readCall(sessionID, "call-sub", "sub/file.txt"))

      // The durable claim on the prior synthetic prevents re-injection; no new synthetic.
      expect(yield* synthetics(sessionID)).toHaveLength(1)
    }),
  )

  it.live(
    "discovers AGENTS.md on a directory listing, including the listed directory's own, and dedups with a later file read",
    () =>
      Effect.gen(function* () {
        const location = yield* Location.Service
        const dir = location.directory
        const rootPath = path.resolve(dir, "AGENTS.md")
        const pkgPath = path.resolve(dir, "packages", "foo", "AGENTS.md")
        yield* mkdir(path.resolve(dir, "packages", "foo"))
        yield* writeAgents(rootPath, "root-instructions")
        yield* writeAgents(pkgPath, "pkg-instructions")
        yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "packages", "foo", "file.txt"), "content"))

        const session = yield* Session.Service
        const registry = yield* Tool.Service
        const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id

        // Listing packages/foo/ discovers its own AGENTS.md, walking up to but excluding
        // the Location root (already supplied by core initial instructions).
        yield* executeTool(registry, readCall(sessionID, "call-list", "packages/foo"))

        const firstInjected = yield* synthetics(sessionID)
        expect(firstInjected).toHaveLength(1)
        expect(firstInjected[0]!.text).toBe(`Instructions from: ${pkgPath}\npkg-instructions`)
        expect(firstInjected[0]!.description).toBe(`Loaded ${path.relative(dir, pkgPath)}`)
        expect(firstInjected[0]!.metadata).toEqual({ instruction: { paths: [pkgPath], retained: true } })
        expect(firstInjected[0]!.text).not.toContain("root-instructions")

        // A subsequent file read under the listed directory is a dedup: pkg's AGENTS.md is
        // already injected for this session, so nothing new is emitted.
        yield* executeTool(registry, readCall(sessionID, "call-file", "packages/foo/file.txt"))

        expect(yield* synthetics(sessionID)).toHaveLength(1)
      }),
  )

  it.live("retains discovered nested instructions across repeated compaction without repeating their body", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const subPath = path.resolve(dir, "sub", "AGENTS.md")
      yield* mkdir(path.resolve(dir, "sub"))
      yield* writeAgents(path.resolve(dir, "AGENTS.md"), "root-instructions")
      yield* writeAgents(subPath, "sub-instructions")
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "file.txt"), "content"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const bus = yield* Bus.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id
      yield* prepared(sessionID)

      yield* executeTool(registry, readCall(sessionID, "call-before", "sub/file.txt"))
      const discovered = yield* synthetics(sessionID)
      expect(discovered.map((message) => message.metadata)).toEqual([
        { instruction: { paths: [subPath], retained: true } },
      ])
      expect(JSON.stringify((yield* prepared(sessionID)).request).match(/sub-instructions/g)).toHaveLength(1)

      for (const reason of ["auto", "manual"] as const) {
        yield* bus.publish(SessionEvent.Compaction.Started, { sessionID, reason })
        yield* bus.publish(
          SessionEvent.Compaction.Ended,
          { sessionID, reason, text: "summary" },
          reason === "auto" ? { metadata: { keepID: discovered[0]!.id } } : undefined,
        )
        expect(yield* synthetics(sessionID)).toHaveLength(0)
        const resumed = yield* prepared(sessionID)
        expect(resumed.request.system.map((part) => part.text).join("\n")).toContain("sub-instructions")
        expect(JSON.stringify(resumed.request).match(/sub-instructions/g)).toHaveLength(1)
        yield* executeTool(registry, readCall(sessionID, `call-after-${reason}`, "sub/file.txt"))
        expect(yield* synthetics(sessionID)).toHaveLength(0)
      }
    }),
  )

  it.live("shares identical retained bodies after compaction without changing path order or eligibility", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      const shared = "shared-worktree-rule"
      const distinct = "distinct-worktree-rule"
      const paths = []
      for (const [dir, body] of [
        ["first", shared],
        ["middle", distinct],
        ["last", shared],
      ] as const) {
        const file = path.resolve(location.directory, dir, "AGENTS.md")
        paths.push(file)
        yield* mkdir(path.dirname(file))
        yield* writeAgents(file, body)
        yield* executeTool(registry, readCall(sessionID, dir, file))
      }
      yield* prepared(sessionID)
      yield* compact(sessionID)
      const instructions = yield* SessionInstructions.Service
      const { db } = yield* Database.Service
      const key = Instructions.Key.make("core/session-instructions")
      const labels = (text: string) => [...text.matchAll(/^Instructions from: (.+)$/gm)].map((match) => match[1])

      const baseline = (yield* prepared(sessionID)).request.system.map((part) => part.text).join("\n")
      expect(labels(baseline)).toEqual(paths)
      expect(baseline.split(shared)).toHaveLength(2)
      expect(baseline.split(distinct)).toHaveLength(2)
      expect(baseline.split(`Instructions from: ${paths[2]}`)[1]).toContain(paths[0])

      // Request assembly renders this stored baseline; a deny on the first copy moves the body to the next one.
      const deniedSources = yield* instructions.source({
        sessionID,
        policy: Permission.Policy.fromRules([{ action: "read", resource: "first/AGENTS.md", effect: "deny" }]),
      })
      const denied = Instructions.join(yield* InstructionState.initial(db, sessionID, deniedSources))
      expect(denied).not.toContain(paths[0])
      expect(denied.split(shared)).toHaveLength(2)
      expect(denied.split(`Instructions from: ${paths[2]}`)[1]).toContain(shared)

      const edited = "edited-first-rule"
      yield* writeAgents(paths[0], edited)
      const updated = (yield* prepared(sessionID)).request
      const unchanged = updated.system.map((part) => part.text).join("\n")
      expect(labels(unchanged)).toEqual(paths)
      expect(unchanged.split(shared)).toHaveLength(2)
      expect(unchanged).not.toContain(edited)
      const notices = updated.messages.map((message) => JSON.stringify(message)).filter((text) => text.includes(edited))
      expect(notices).toHaveLength(1)
      expect(notices[0]).toContain(paths[0])
      expect(notices[0]).not.toContain(paths[2])
      expect(yield* InstructionState.currentValue(db, sessionID, key)).toEqual([
        { path: paths[0], content: edited },
        { path: paths[1], content: distinct },
        { path: paths[2], content: shared },
      ])

      yield* compact(sessionID)
      const rebuilt = (yield* prepared(sessionID)).request.system.map((part) => part.text).join("\n")
      expect(labels(rebuilt)).toEqual(paths)
      for (const body of [edited, distinct, shared]) expect(rebuilt.split(body)).toHaveLength(2)
      expect(rebuilt.split(`Instructions from: ${paths[2]}`)[1]).toContain(shared)
      expect(rebuilt.split(`Instructions from: ${paths[2]}`)[1]).not.toContain(paths[0])
    }),
  )

  it.live("recovers proven legacy discoveries on the first request after a completed compaction", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const subPath = path.resolve(dir, "sub", "AGENTS.md")
      const deepPath = path.resolve(dir, "sub", "deep", "AGENTS.md")
      yield* mkdir(path.dirname(deepPath))
      yield* writeAgents(subPath, "legacy-sub-marker")
      yield* writeAgents(deepPath, "legacy-deep-marker")
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "deep", "file.txt"), "content"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id
      yield* legacyDiscovery(
        sessionID,
        `Instructions from: ${deepPath}\nlegacy-deep-marker\n\nInstructions from: ${subPath}\nlegacy-sub-marker`,
        [deepPath, subPath],
      )
      const legacy = (yield* synthetics(sessionID))[0]
      if (!legacy) return yield* Effect.die(new Error("Missing legacy discovery"))
      yield* prepared(sessionID)
      yield* compact(sessionID)

      const first = JSON.stringify((yield* prepared(sessionID)).request)
      expect(first.match(/legacy-deep-marker/g)).toHaveLength(1)
      expect(first.match(/legacy-sub-marker/g)).toHaveLength(1)
      yield* executeTool(registry, readCall(sessionID, "legacy-reread", "sub/deep/file.txt"))
      expect(yield* synthetics(sessionID)).toEqual([])

      yield* compact(sessionID)
      const resumed = yield* prepared(sessionID)
      expect(resumed.request.system.map((part) => part.text).join("\n")).toContain("legacy-sub-marker")
      expect(JSON.stringify(resumed.request).match(/legacy-deep-marker/g)).toHaveLength(1)

      const bus = yield* Bus.Service
      yield* bus.publish(SessionEvent.RevertEvent.Committed, { sessionID, to: legacy.id })
      expect(JSON.stringify((yield* prepared(sessionID)).request)).not.toContain("legacy-sub-marker")
      yield* executeTool(registry, readCall(sessionID, "after-revert", "sub/deep/file.txt"))
      expect((yield* synthetics(sessionID)).map((message) => message.metadata)).toEqual([
        { instruction: { paths: [deepPath, subPath], retained: true } },
      ])
    }),
  )

  it.live("skips stale, missing, mixed, foreign and still-visible legacy discoveries", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const file = (name: string) => path.resolve(dir, name, "AGENTS.md")
      const external = yield* tmpdirScoped()
      const foreign = path.join(external.path, "AGENTS.md")
      for (const [target, body] of [
        [file("proven"), "proven-body"],
        [file("stale"), "stale-new-body"],
        [file("gone"), "gone-body"],
        [file("mixed-a"), "mixed-kept-body"],
        [file("mixed-b"), "mixed-new-body"],
        [file("visible"), "visible-body"],
        [foreign, "foreign-body"],
      ] as const) {
        yield* mkdir(path.dirname(target))
        yield* writeAgents(target, body)
      }
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "stale", "file.txt"), "content"))
      yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "visible", "file.txt"), "content"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id
      for (const [target, body] of [
        [file("proven"), "proven-body"],
        [file("stale"), "stale-old-body"],
        [file("gone"), "gone-body"],
        [foreign, "foreign-body"],
      ] as const)
        yield* legacyDiscovery(sessionID, `Instructions from: ${target}\n${body}`, [target])
      yield* legacyDiscovery(
        sessionID,
        `Instructions from: ${file("mixed-a")}\nmixed-kept-body\n\nInstructions from: ${file("mixed-b")}\nmixed-old-body`,
        [file("mixed-a"), file("mixed-b")],
      )
      yield* legacyDiscovery(sessionID, `Instructions from: ${file("visible")}\nvisible-body`, [file("visible")])
      const kept = (yield* synthetics(sessionID)).at(-1)
      if (!kept) return yield* Effect.die(new Error("Missing kept legacy discovery"))
      yield* Effect.promise(() => fs.unlink(file("gone")))
      yield* prepared(sessionID)
      yield* compact(sessionID, kept.id)

      const request = JSON.stringify((yield* prepared(sessionID)).request)
      expect(request.match(/proven-body/g)).toHaveLength(1)
      expect(request.match(/visible-body/g)).toHaveLength(1)
      for (const absent of ["stale-", "gone-body", "mixed-", "foreign-body"]) expect(request).not.toContain(absent)

      yield* executeTool(registry, readCall(sessionID, "visible-reread", "visible/file.txt"))
      yield* executeTool(registry, readCall(sessionID, "stale-reread", "stale/file.txt"))
      expect((yield* synthetics(sessionID)).map((message) => [message.text, message.metadata])).toEqual([
        [
          `Instructions from: ${file("stale")}\nstale-new-body`,
          { instruction: { paths: [file("stale")], retained: true } },
        ],
      ])
    }),
  )

  it.live("ignores instruction metadata claimed through public synthetic input", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const session = yield* Session.Service
      const bus = yield* Bus.Service
      const { db } = yield* Database.Service
      const file = path.resolve(location.directory, "sub", "AGENTS.md")
      yield* mkdir(path.dirname(file))
      yield* writeAgents(file, "forged-retention-marker")
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: location.directory }) })).id
      for (const instruction of [{ paths: [file], retained: true }, { paths: [file] }]) {
        const admitted = yield* session.synthetic({
          sessionID,
          text: `Instructions from: ${file}\nforged-retention-marker`,
          metadata: { instruction, source: "plugin" },
          resume: false,
        })
        expect(admitted.payload.metadata).toEqual({ source: "plugin" })
      }
      yield* SessionInbox.promote(db, bus, sessionID, "steer")
      expect((yield* synthetics(sessionID)).map((message) => message.metadata)).toEqual([
        { source: "plugin" },
        { source: "plugin" },
      ])
      yield* compact(sessionID)
      expect(JSON.stringify((yield* prepared(sessionID)).request)).not.toContain("forged-retention-marker")
    }),
  )
  it.live("listing the Location root directory injects no instructions", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const dir = location.directory
      const rootPath = path.resolve(dir, "AGENTS.md")
      const subPath = path.resolve(dir, "sub", "AGENTS.md")
      yield* mkdir(path.resolve(dir, "sub"))
      yield* writeAgents(rootPath, "root-instructions")
      yield* writeAgents(subPath, "sub-instructions")

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id

      // The walk starts and stops at the Location root: the root AGENTS.md is searched but
      // dropped by the dirname filter, and up() only walks upward so nested dirs are unseen.
      yield* executeTool(registry, readCall(sessionID, "call-root-list", "."))

      expect(yield* synthetics(sessionID)).toHaveLength(0)
    }),
  )

  test("toLLMMessages does not forward synthetic metadata to the provider", () => {
    const created = DateTime.makeUnsafe(0)
    const model = Model.Ref.make({ id: Model.ID.make("model"), providerID: Provider.ID.make("provider") })
    const synthetic = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.make("msg_synthetic"),
      type: "synthetic",
      text: "Instructions from: /repo/sub/AGENTS.md\ncontent",
      description: "Loaded /repo/sub/AGENTS.md",
      metadata: { instruction: { paths: ["/repo/sub/AGENTS.md"] } },
      time: { created },
    })
    const messages = toLLMMessages([synthetic], model)
    expect(messages).toHaveLength(1)
    expect(messages[0]!.role).toBe("user")
    expect(messages[0]!.content).toEqual([{ type: "text", text: "Instructions from: /repo/sub/AGENTS.md\ncontent" }])
  })

  it.live("discovers and injects AGENTS.md walking upward on a paired Windows machine", () =>
    Effect.gen(function* () {
      const locationService = yield* Location.Service
      const machines = yield* Machines.Service
      const id = yield* machines.add("win")
      const worker = yield* makeWorker({ connect: (connection) => machines.connect(id, connection) }, undefined, {
        os: "win32",
        home: "C:\\Users\\worker",
        shell: "pwsh",
      })
      yield* worker.restore
      const machine = yield* machines.get(id)
      yield* machine.files.write("C:\\AGENTS.md", bytes("drive-root"))
      yield* machine.files.write("C:\\repo\\AGENTS.md", bytes("repo-rules"))
      yield* machine.files.write("C:\\repo\\sub\\AGENTS.md", bytes("sub-rules"))
      yield* machine.files.write("C:\\repo\\sub\\CLAUDE.md", bytes("sub-claude"))
      yield* machine.files.write("C:\\repo\\sub\\file.ts", bytes("export const ok = true\n"))
      yield* machine.files.write("C:\\repo\\other\\AGENTS.md", bytes("other-rules"))
      yield* machine.files.write("C:\\repo\\other\\file2.ts", bytes("export const two = 2\n"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({
        location: Location.Ref.make({ directory: locationService.directory }),
      })).id

      const read = yield* executeTool(registry, readCall(sessionID, "call-win", "win:C:\\repo\\sub\\file.ts"))
      expect(read.status).toBe("completed")

      const first = yield* synthetics(sessionID)
      expect(first).toHaveLength(1)
      expect(first[0]!.text).toBe(
        [
          "Instructions from: win:C:\\repo\\sub\\AGENTS.md\nsub-rules",
          "Instructions from: win:C:\\repo\\AGENTS.md\nrepo-rules",
          "Instructions from: win:C:\\AGENTS.md\ndrive-root",
        ].join("\n\n"),
      )
      expect(first[0]!.metadata).toEqual({
        instruction: {
          paths: ["win:C:\\repo\\sub\\AGENTS.md", "win:C:\\repo\\AGENTS.md", "win:C:\\AGENTS.md"],
        },
      })
      expect(first[0]!.text).not.toContain("sub-claude")

      // Direct read of AGENTS.md on the Windows machine does not re-inject itself.
      yield* executeTool(registry, readCall(sessionID, "call-win-self", "win:C:\\repo\\other\\AGENTS.md"))
      expect(yield* synthetics(sessionID)).toHaveLength(1)

      // Sibling read injects only the new other/AGENTS.md; already-injected repo and drive-root dirs are
      // skipped before issuing any WAN read RPCs.
      worker.received.length = 0
      yield* executeTool(registry, readCall(sessionID, "call-win-other", "win:C:\\repo\\other\\file2.ts"))
      const second = yield* synthetics(sessionID)
      expect(second).toHaveLength(2)
      expect(second[1]!.text).toBe("Instructions from: win:C:\\repo\\other\\AGENTS.md\nother-rules")
      const probed = worker.received.flatMap((msg) => (msg.type === "fs" && msg.call === "read" ? [msg.path] : []))
      expect(probed).not.toContain("C:\\repo\\AGENTS.md")
      expect(probed).not.toContain("C:\\AGENTS.md")
    }),
  )

  it.live("normalizes Windows drive-letter case for dedupe and walks Windows UNC paths", () =>
    Effect.gen(function* () {
      const locationService = yield* Location.Service
      const machines = yield* Machines.Service
      const id = yield* machines.add("win-case")
      const worker = yield* makeWorker({ connect: (connection) => machines.connect(id, connection) }, undefined, {
        os: "win32",
        home: "C:\\Users\\worker",
        shell: "pwsh",
      })
      yield* worker.restore
      const machine = yield* machines.get(id)
      // Seed both drive spellings (modeling case-insensitive NTFS) and a UNC share tree.
      yield* machine.files.write("c:\\repo\\AGENTS.md", bytes("repo-rules"))
      yield* machine.files.write("C:\\repo\\AGENTS.md", bytes("repo-rules"))
      yield* machine.files.write("c:\\repo\\sub\\file.ts", bytes("a\n"))
      yield* machine.files.write("C:\\repo\\other\\file2.ts", bytes("b\n"))
      yield* machine.files.write("\\\\server\\share\\AGENTS.md", bytes("share-root"))
      yield* machine.files.write("\\\\server\\share\\repo\\AGENTS.md", bytes("share-repo"))
      yield* machine.files.write("\\\\server\\share\\repo\\sub\\file.ts", bytes("c\n"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({
        location: Location.Ref.make({ directory: locationService.directory }),
      })).id

      yield* executeTool(registry, readCall(sessionID, "call-lower", "win-case:c:\\repo\\sub\\file.ts"))
      expect(yield* synthetics(sessionID)).toHaveLength(1)

      // Uppercase C: matches lowercase c: in the ledger without re-reading or re-injecting.
      worker.received.length = 0
      yield* executeTool(registry, readCall(sessionID, "call-upper", "win-case:C:\\repo\\other\\file2.ts"))
      expect(yield* synthetics(sessionID)).toHaveLength(1)
      const probed = worker.received.flatMap((msg) => (msg.type === "fs" && msg.call === "read" ? [msg.path] : []))
      expect(probed).not.toContain("C:\\repo\\AGENTS.md")

      // UNC share path walks up to \\server\share\ cleanly.
      yield* executeTool(registry, readCall(sessionID, "call-unc", "win-case:\\\\server\\share\\repo\\sub\\file.ts"))
      const afterUnc = yield* synthetics(sessionID)
      expect(afterUnc).toHaveLength(2)
      expect(afterUnc[1]!.text).toBe(
        [
          "Instructions from: win-case:\\\\server\\share\\repo\\AGENTS.md\nshare-repo",
          "Instructions from: win-case:\\\\server\\share\\AGENTS.md\nshare-root",
        ].join("\n\n"),
      )
    }),
  )

  it.live(
    "does not re-inject the Location root AGENTS.md when reading a local file while cwd is on a paired machine",
    () =>
      Effect.gen(function* () {
        const locationService = yield* Location.Service
        const dir = locationService.directory
        const rootPath = path.resolve(dir, "AGENTS.md")
        const subPath = path.resolve(dir, "sub", "AGENTS.md")
        yield* mkdir(path.dirname(subPath))
        yield* writeAgents(rootPath, "local-root-rules")
        yield* writeAgents(subPath, "local-sub-rules")
        yield* Effect.promise(() => fs.writeFile(path.resolve(dir, "sub", "file.txt"), "local\n"))

        const machines = yield* Machines.Service
        const id = yield* machines.add("remote-cwd")
        const worker = yield* makeWorker({ connect: (connection) => machines.connect(id, connection) }, undefined, {
          os: "linux",
          home: "/home/worker",
        })
        yield* worker.restore
        const machine = yield* machines.get(id)

        const session = yield* Session.Service
        const registry = yield* Tool.Service
        const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: dir }) })).id

        yield* executeTool(
          registry,
          readCall(sessionID, "call-local-with-remote-cwd", `local:${path.resolve(dir, "sub", "file.txt")}`),
        ).pipe(
          Effect.provideService(Environment.CurrentWorkingDirectory, {
            absolute: AbsolutePath.make("/home/worker/x"),
            environment: machine,
          }),
        )

        const injected = yield* synthetics(sessionID)
        expect(injected).toHaveLength(1)
        expect(injected[0]!.text).toBe(`Instructions from: ${subPath}\nlocal-sub-rules`)
        expect(injected[0]!.text).not.toContain("local-root-rules")
      }),
  )

  it.live("discovers AGENTS.md on a paired POSIX machine and stops exclusive of a matching machine cwd", () =>
    Effect.gen(function* () {
      const locationService = yield* Location.Service
      const machines = yield* Machines.Service
      const id = yield* machines.add("pro")
      const worker = yield* makeWorker({ connect: (connection) => machines.connect(id, connection) }, undefined, {
        os: "linux",
        home: "/home/worker",
      })
      yield* worker.restore
      const machine = yield* machines.get(id)
      yield* machine.files.write("/home/worker/code/opencode/AGENTS.md", bytes("opencode-root"))
      yield* machine.files.write("/home/worker/code/opencode/packages/app/CLAUDE.md", bytes("app-claude"))
      yield* machine.files.write("/home/worker/code/opencode/packages/app/src/foo.tsx", bytes("export const x = 1\n"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service

      // Without a cwd on pro, walks all ancestors on pro and injects both app/CLAUDE.md and opencode/AGENTS.md.
      const s1 = (yield* session.create({ location: Location.Ref.make({ directory: locationService.directory }) })).id
      yield* executeTool(registry, readCall(s1, "call-pro", "pro:~/code/opencode/packages/app/src/foo.tsx"))
      const injected1 = yield* synthetics(s1)
      expect(injected1).toHaveLength(1)
      expect(injected1[0]!.text).toBe(
        [
          "Instructions from: pro:/home/worker/code/opencode/packages/app/CLAUDE.md\napp-claude",
          "Instructions from: pro:/home/worker/code/opencode/AGENTS.md\nopencode-root",
        ].join("\n\n"),
      )

      // With CurrentWorkingDirectory set to pro:/home/worker/code/opencode, stops exclusive of that cwd.
      const s2 = (yield* session.create({ location: Location.Ref.make({ directory: locationService.directory }) })).id
      yield* executeTool(registry, readCall(s2, "call-pro-cwd", "packages/app/src/foo.tsx")).pipe(
        Effect.provideService(Environment.CurrentWorkingDirectory, {
          absolute: AbsolutePath.make("/home/worker/code/opencode"),
          environment: machine,
        }),
      )
      const injected2 = yield* synthetics(s2)
      expect(injected2).toHaveLength(1)
      expect(injected2[0]!.text).toBe(
        "Instructions from: pro:/home/worker/code/opencode/packages/app/CLAUDE.md\napp-claude",
      )
    }),
  )

  it.live("stops at the paired machine's home directory and never loads /AGENTS.md outside home", () =>
    Effect.gen(function* () {
      const locationService = yield* Location.Service
      const machines = yield* Machines.Service
      const id = yield* machines.add("home-bound")
      const worker = yield* makeWorker({ connect: (connection) => machines.connect(id, connection) }, undefined, {
        os: "linux",
        home: "/home/worker",
      })
      yield* worker.restore
      const machine = yield* machines.get(id)
      yield* machine.files.write("/AGENTS.md", bytes("root-outside-home"))
      yield* machine.files.write("/home/AGENTS.md", bytes("parent-outside-home"))
      yield* machine.files.write("/home/worker/AGENTS.md", bytes("home-rules"))
      yield* machine.files.write("/home/worker/code/app/AGENTS.md", bytes("app-rules"))
      yield* machine.files.write("/home/worker/code/app/file.ts", bytes("export const x = 1\n"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({
        location: Location.Ref.make({ directory: locationService.directory }),
      })).id

      worker.received.length = 0
      yield* executeTool(registry, readCall(sessionID, "call-home-bound", "home-bound:~/code/app/file.ts"))

      const injected = yield* synthetics(sessionID)
      expect(injected).toHaveLength(1)
      expect(injected[0]!.text).toBe(
        [
          "Instructions from: home-bound:/home/worker/code/app/AGENTS.md\napp-rules",
          "Instructions from: home-bound:/home/worker/AGENTS.md\nhome-rules",
        ].join("\n\n"),
      )
      expect(injected[0]!.text).not.toContain("root-outside-home")
      expect(injected[0]!.text).not.toContain("parent-outside-home")
      const probed = worker.received.flatMap((msg) => (msg.type === "fs" && msg.call === "read" ? [msg.path] : []))
      expect(probed).not.toContain("/AGENTS.md")
      expect(probed).not.toContain("/home/AGENTS.md")
    }),
  )

  it.live("stops at the paired machine's home directory even when cwd is elsewhere on that same machine", () =>
    Effect.gen(function* () {
      const locationService = yield* Location.Service
      const machines = yield* Machines.Service
      const id = yield* machines.add("home-cwd-bound")
      const worker = yield* makeWorker({ connect: (connection) => machines.connect(id, connection) }, undefined, {
        os: "linux",
        home: "/home/worker",
      })
      yield* worker.restore
      const machine = yield* machines.get(id)
      yield* machine.files.write("/AGENTS.md", bytes("root-outside-home"))
      yield* machine.files.write("/home/AGENTS.md", bytes("parent-outside-home"))
      yield* machine.files.write("/home/worker/AGENTS.md", bytes("home-rules"))
      yield* machine.files.write("/home/worker/code/other/AGENTS.md", bytes("other-rules"))
      yield* machine.files.write("/home/worker/code/other/file.ts", bytes("export const x = 1\n"))
      yield* machine.files.write("/srv/work/app/AGENTS.md", bytes("cwd-rules"))

      const session = yield* Session.Service
      const registry = yield* Tool.Service
      const sessionID = (yield* session.create({
        location: Location.Ref.make({ directory: locationService.directory }),
      })).id

      worker.received.length = 0
      yield* executeTool(
        registry,
        readCall(sessionID, "call-home-with-cwd", "home-cwd-bound:~/code/other/file.ts"),
      ).pipe(
        Effect.provideService(Environment.CurrentWorkingDirectory, {
          absolute: AbsolutePath.make("/srv/work/app"),
          environment: machine,
        }),
      )

      const injected = yield* synthetics(sessionID)
      expect(injected).toHaveLength(1)
      expect(injected[0]!.text).toBe(
        [
          "Instructions from: home-cwd-bound:/home/worker/code/other/AGENTS.md\nother-rules",
          "Instructions from: home-cwd-bound:/home/worker/AGENTS.md\nhome-rules",
        ].join("\n\n"),
      )
      expect(injected[0]!.text).not.toContain("root-outside-home")
      expect(injected[0]!.text).not.toContain("parent-outside-home")
      const probed = worker.received.flatMap((msg) => (msg.type === "fs" && msg.call === "read" ? [msg.path] : []))
      expect(probed).not.toContain("/AGENTS.md")
      expect(probed).not.toContain("/home/AGENTS.md")
    }),
  )

  testEffect(Layer.empty).live(
    "bounds local project reads at the Location root even when cwd moved outside the project",
    () =>
      withTempDir((tmp) =>
        Effect.gen(function* () {
          const repoDir = AbsolutePath.make(path.resolve(tmp.path, "repo"))
          const scratchDir = AbsolutePath.make(path.resolve(tmp.path, "scratch"))
          const abovePath = path.resolve(tmp.path, "AGENTS.md")
          const rootPath = path.resolve(repoDir, "AGENTS.md")
          const subPath = path.resolve(repoDir, "sub", "AGENTS.md")
          const filePath = path.resolve(repoDir, "sub", "file.txt")
          yield* mkdir(path.dirname(subPath))
          yield* mkdir(scratchDir)
          yield* writeAgents(abovePath, "above-location-rules")
          yield* writeAgents(rootPath, "location-root-rules")
          yield* writeAgents(subPath, "sub-rules")
          yield* Effect.promise(() => fs.writeFile(filePath, "content\n"))

          const localLayer = AppNodeBuilder.build(
            LayerNode.group([
              Database.node,
              Bus.node,
              SessionProjector.node,
              SessionStore.node,
              Session.node,
              Location.node,
              Environment.node,
              FSUtil.node,
              FileAccess.node,
              readToolNode,
              Tool.node,
              PluginHooks.node,
              SessionInstructions.node,
              Skill.node,
              Global.node,
              Image.node,
            ]),
            [
              Project.node.replace(globalProjectNode),
              SessionExecution.node.replace(SessionExecution.noopLayer),
              Location.node.replace(
                Layer.succeed(
                  Location.Service,
                  Location.Service.of(location(Location.Ref.make({ directory: repoDir }))),
                ),
              ),
              Permission.node.replace(permission),
              Config.node.replace(config),
              Image.node.replace(imageLayer),
            ],
          )

          yield* Effect.gen(function* () {
            const environment = yield* Environment.Service
            const session = yield* Session.Service
            const registry = yield* Tool.Service
            const sessionID = (yield* session.create({ location: Location.Ref.make({ directory: repoDir }) })).id

            yield* executeTool(registry, readCall(sessionID, "call-local-moved-cwd", filePath)).pipe(
              Effect.provideService(Environment.CurrentWorkingDirectory, {
                absolute: scratchDir,
                environment,
              }),
            )

            const injected = yield* synthetics(sessionID)
            expect(injected).toHaveLength(1)
            expect(injected[0]!.text).toBe(`Instructions from: ${subPath}\nsub-rules`)
            expect(injected[0]!.text).not.toContain("location-root-rules")
            expect(injected[0]!.text).not.toContain("above-location-rules")
          }).pipe(Effect.provide(localLayer))
        }),
      ),
  )

  testEffect(Layer.empty).live(
    "discovers subdirectory AGENTS.md on a wrk_ workspace Location without touching host disk",
    () => {
      const workspaceID = Workspace.ID.make("wrk_read_instr")
      const workspaceEnv = Environment.workspace(workspaceID, Environment.makeMemoryDriver())
      const wrkLayer = AppNodeBuilder.build(
        LayerNode.group([
          Database.node,
          Bus.node,
          SessionProjector.node,
          SessionStore.node,
          Session.node,
          Location.node,
          Environment.node,
          FSUtil.node,
          FileAccess.node,
          readToolNode,
          Tool.node,
          PluginHooks.node,
          SessionInstructions.node,
          Skill.node,
          Global.node,
          Image.node,
        ]),
        [
          Project.node.replace(globalProjectNode),
          SessionExecution.node.replace(SessionExecution.noopLayer),
          Environment.node.replace(Layer.succeed(Environment.Service, workspaceEnv)),
          Location.node.replace(
            Layer.succeed(
              Location.Service,
              Location.Service.of(location({ directory: AbsolutePath.make("/workspace"), workspaceID })),
            ),
          ),
          Permission.node.replace(permission),
          Config.node.replace(config),
          Image.node.replace(imageLayer),
        ],
      )
      return Effect.gen(function* () {
        yield* workspaceEnv.files.write("/workspace/AGENTS.md", bytes("workspace-root"))
        yield* workspaceEnv.files.write("/workspace/sub/AGENTS.md", bytes("workspace-sub"))
        yield* workspaceEnv.files.write("/workspace/sub/file.ts", bytes("export const ok = true\n"))

        const session = yield* Session.Service
        const registry = yield* Tool.Service
        const sessionID = (yield* session.create({
          location: Location.Ref.make({ directory: AbsolutePath.make("/workspace"), workspaceID }),
        })).id

        yield* executeTool(registry, readCall(sessionID, "call-wrk", "sub/file.ts"))
        const injected = yield* synthetics(sessionID)
        expect(injected).toHaveLength(1)
        expect(injected[0]!.text).toBe("Instructions from: /workspace/sub/AGENTS.md\nworkspace-sub")
        expect(injected[0]!.description).toBe("Loaded sub/AGENTS.md")
      }).pipe(Effect.provide(wrkLayer))
    },
  )
})
