import { Agent } from "@opencode/core/agent"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
import { PluginPromise } from "@opencode/core/plugin/promise"
import { AbsolutePath } from "@opencode/core/schema"
import { makePluginTestLayer } from "./fixture"
import { describe, expect } from "bun:test"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { CodeModeApi } from "@opencode/core/codemode/api"
import { Config } from "@opencode/core/config"
import { Environment } from "@opencode/core/environment/index"
import { Workspace } from "@opencode/core/workspace"
import { Document, Info } from "@opencode/schema/config"
import { Effect, Layer, Stream } from "effect"
import { SkillPlugin } from "@opencode/core/plugin/skill"
import { Skill } from "@opencode/core/skill"
import { Flag } from "@opencode/core/flag"
import { testEffect } from "../lib/effect"
import { host } from "./host"

const it = testEffect(AppNodeBuilder.build(Skill.node))
/** The tool and skill plugins read the environment to decide what only the server's host may offer. */
const localEnvironment = Layer.succeed(
  Environment.Service,
  Environment.make(Environment.localID, Environment.makeMemoryDriver(), { local: true }),
)
const sandboxEnvironment = Layer.succeed(
  Environment.Service,
  Environment.workspace(Workspace.ID.make("wrk_skill"), Environment.makeMemoryDriver()),
)
const liveApi = Layer.succeed(CodeModeApi.Service, { fetch: () => Effect.succeed(new Response("ok")) })
const config = (plugins: Info["plugins"] = []) =>
  Layer.succeed(
    Config.Service,
    Config.Service.of({
      entries: () => Effect.succeed([new Document({ type: "document", info: new Info({ plugins }) })]),
      changes: () => Stream.never,
    }),
  )

describe("SkillPlugin.Plugin", () => {
  it.effect("registers built-in skills", () =>
    Effect.gen(function* () {
      const skill = yield* Skill.Service
      yield* SkillPlugin.Plugin.effect(
        host({
          app: { name: "test", version: "1.2.3", channel: "beta" },
          skill: {
            list: () => Effect.die("unused skill.list"),
            hook: () => Effect.die("unused skill.hook"),
            transform: skill.transform,
            reload: skill.reload,
          },
        }),
      ).pipe(
        Effect.provide(config()),
        Effect.provide(Flag.testLayer()),
        Effect.provide(localEnvironment),
        Effect.provide(liveApi),
      )
      const skills = yield* skill.list()
      const report = skills.find((item) => item.id === "report")

      expect(skills).toContainEqual(
        expect.objectContaining({
          id: "opencode",
          name: "OpenCode",
          path: "skill://opencode/SKILL.md",
          description: expect.stringContaining("any question about OpenCode itself"),
        }),
      )
      expect(skills).toContainEqual(
        expect.objectContaining({
          id: "report",
          name: "Report",
          path: "skill://report/SKILL.md",
          description: expect.stringContaining("opencode issue"),
        }),
      )
      expect(report?.content).toContain("- opencode version: 1.2.3")
      expect(report?.content).toContain("- install/channel: beta")
    }),
  )

  it.effect("reports canonical configured plugin sources with existing labels and ordering", () =>
    Effect.gen(function* () {
      const skill = yield* Skill.Service
      yield* SkillPlugin.Plugin.effect(
        host({
          skill: {
            list: () => Effect.die("unused skill.list"),
            hook: () => Effect.die("unused skill.hook"),
            transform: skill.transform,
            reload: skill.reload,
          },
        }),
      )
      const report = (yield* skill.list()).find((item) => item.id === "report")
      expect(report?.content).toContain("- Active plugins: -disabled, local.ts, package-plugin, package-plugin")
    }).pipe(
      Effect.provide(
        config(["package-plugin", "-disabled", "local.ts", { package: "package-plugin", options: { enabled: true } }]),
      ),
      Effect.provide(Flag.testLayer()),
      Effect.provide(localEnvironment),
      Effect.provide(liveApi),
    ),
  )

  it.effect("leaves opencode:// fetch out of the opencode skill in a confined workspace environment", () =>
    Effect.gen(function* () {
      const skill = yield* Skill.Service
      yield* SkillPlugin.Plugin.effect(
        host({
          skill: {
            list: () => Effect.die("unused skill.list"),
            hook: () => Effect.die("unused skill.hook"),
            transform: skill.transform,
            reload: skill.reload,
          },
        }),
      ).pipe(
        Effect.provide(config()),
        Effect.provide(Flag.testLayer([], { app: { channel: "local" } })),
        Effect.provide(sandboxEnvironment),
        Effect.provide(liveApi),
      )
      const opencode = (yield* skill.list()).find((item) => item.id === "opencode")
      expect(opencode?.content).toBe(SkillPlugin.OpencodeContent)
      expect(opencode?.content).not.toContain("opencode://")
    }),
  )

  it.effect("advertises opencode:// fetch in the opencode skill on the server's own environment", () =>
    Effect.gen(function* () {
      const skill = yield* Skill.Service
      yield* SkillPlugin.Plugin.effect(
        host({
          skill: {
            list: () => Effect.die("unused skill.list"),
            hook: () => Effect.die("unused skill.hook"),
            transform: skill.transform,
            reload: skill.reload,
          },
        }),
      ).pipe(
        Effect.provide(config()),
        Effect.provide(Flag.testLayer([], { app: { channel: "local" } })),
        Effect.provide(localEnvironment),
        Effect.provide(liveApi),
      )
      const opencode = (yield* skill.list()).find((item) => item.id === "opencode")
      expect(opencode?.content).toContain("opencode://")
    }),
  )
})

const hostIt = testEffect(makePluginTestLayer(null))
const skillEntry = (id: string, name = id) =>
  Skill.Info.make({
    id: Skill.ID.make(id),
    name: Skill.Name.make(name),
    description: `Guidance for ${name}`,
    path: AbsolutePath.make(`/skills/${id}/SKILL.md`),
    content: `# ${name}`,
  })

describe("PluginHost experimental.skill.list", () => {
  hostIt.live("filters skills by agent rules, session grants, managed policy, and evaluate hooks", () =>
    Effect.gen(function* () {
      const agents = yield* Agent.Service
      const skills = yield* Skill.Service
      const configTest = yield* Config.Test
      const plugins = yield* Plugin.Service
      const context = yield* PluginHost.make(plugins, "test")

      const parentAgent = Agent.ID.make("parent-actor")
      const childAgent = Agent.ID.make("child-actor")
      yield* agents.transform((editor) => {
        editor.update(parentAgent, (agent) => {
          agent.permissions.push(
            { action: "*", resource: "*", effect: "allow" },
            { action: "skill", resource: "wiki-*", effect: "deny" },
            { action: "skill", resource: "ask-skill", effect: "ask" },
            { action: "skill", resource: "browser", effect: "deny" },
          )
        })
        editor.update(childAgent, (agent) => {
          agent.permissions.push(
            { action: "*", resource: "*", effect: "allow" },
            { action: "skill", resource: "child-denied", effect: "deny" },
            { action: "skill", resource: "browser", effect: "deny" },
          )
        })
      })

      yield* skills.transform((editor) => {
        editor.add(skillEntry("allowed", "Allowed"))
        editor.add(skillEntry("ask-skill", "Ask Skill"))
        editor.add(skillEntry("browser", "Browser"))
        editor.add(skillEntry("wiki-secret", "Wiki Secret"))
        editor.add(skillEntry("child-denied", "Child Denied"))
        editor.add(skillEntry("managed-denied", "Managed Denied"))
        editor.add(skillEntry("hook-denied", "Hook Denied"))
      })

      yield* configTest.setEntries([
        new Document({
          type: "document",
          info: new Info({
            policies: [{ action: "tool.use", resource: "skill:managed-denied", effect: "deny" }],
          }),
        }),
      ])

      yield* context.permission.hook("evaluate", (event) => {
        if (event.action === "skill" && event.resources.includes("hook-denied")) {
          event.effect = "deny"
        }
        return Effect.void
      })

      const unattached = yield* context.session.create({ agent: parentAgent })
      const attached = yield* context.session.create({
        agent: parentAgent,
        permissions: [{ action: "skill", resource: "browser", effect: "allow" }],
      })

      const ids = (list: readonly Skill.Info[]) => list.map((item) => String(item.id)).toSorted()

      // No filter returns the catalog unchanged.
      const unfiltered = yield* context.experimental.skill.list()
      expect(ids(unfiltered)).toEqual([
        "allowed",
        "ask-skill",
        "browser",
        "child-denied",
        "hook-denied",
        "managed-denied",
        "wiki-secret",
      ])

      // Unattached parent omits static denies, managed deny, and evaluate-hook deny, while keeping ask.
      const forUnattachedParent = yield* context.experimental.skill.list({
        sessionID: unattached.id,
        agent: parentAgent,
      })
      expect(ids(forUnattachedParent)).toEqual(["allowed", "ask-skill", "child-denied"])

      // Attached session grant overrides agent browser deny for that session only.
      const forAttachedParent = yield* context.experimental.skill.list({
        sessionID: attached.id,
        agent: parentAgent,
      })
      expect(ids(forAttachedParent)).toEqual(["allowed", "ask-skill", "browser", "child-denied"])

      // Agent-only filter (unborn child session) still omits browser, child-denied, and managed-denied.
      const forChildOnly = yield* context.experimental.skill.list({ agent: childAgent })
      expect(ids(forChildOnly)).toEqual(["allowed", "ask-skill", "hook-denied", "wiki-secret"])

      // Unknown agent fails closed.
      const forUnknown = yield* context.experimental.skill.list({ agent: Agent.ID.make("missing-agent") })
      expect(forUnknown).toEqual([])

      // Promise plugins receive the same filtered and unfiltered results.
      let promiseUnfiltered: readonly Skill.Info[] = []
      let promiseFiltered: readonly Skill.Info[] = []
      yield* PluginPromise.fromPromise({
        id: "test.skill-list",
        async setup(ctx) {
          promiseUnfiltered = await ctx.experimental.skill.list()
          promiseFiltered = await ctx.experimental.skill.list({ sessionID: unattached.id, agent: parentAgent })
        },
      }).effect(context)
      expect(ids(promiseUnfiltered)).toEqual(ids(unfiltered))
      expect(ids(promiseFiltered)).toEqual(["allowed", "ask-skill", "child-denied"])
    }),
  )
})
