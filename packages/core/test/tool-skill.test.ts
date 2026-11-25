import fs from "fs/promises"
import path from "path"
import { describe, expect } from "bun:test"
import { Effect, Layer } from "effect"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Permission } from "@opencode/core/permission"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionExecution } from "@opencode/core/session/execution"
import { Skill } from "@opencode/core/skill"
import { Config } from "@opencode/core/config"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { Location } from "@opencode/core/location"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Plugin } from "@opencode/core/plugin"
import { PluginSupervisor } from "@opencode/core/plugin/supervisor"
import { SkillTool } from "@opencode/core/tool/plugin/skill"
import { Tool } from "@opencode/core/tool"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { tempGlobalLayer } from "./fixture/global"
import { Image } from "@opencode/core/image"
import { it } from "./lib/effect"
import { imagePassthrough } from "./lib/image"
import { permissionLayer } from "./lib/permission"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { toolIdentity, executeTool, registerToolPlugin, toolDefinitions } from "./lib/tool"
import { registerIntegrationPolicy, setOrganizationPolicy } from "./fixture/policy"

// The skill tool activates through the common native Session skill owner, so it runs against a real Session.
const skillToolSupervisor = makeLocationNode({
  name: "test/skill-tool-plugins",
  layer: Layer.effectDiscard(registerToolPlugin(SkillTool.Plugin)),
  deps: [Tool.node, Session.node, Skill.node],
})

const inSession = <A, E, R>(
  directory: string,
  replacements: LayerNode.Replacements,
  body: (session: Session.Info) => Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const locations = yield* LocationServiceMap.Service
    const sessions = yield* Session.Service
    const location = Location.Ref.make({ directory: AbsolutePath.make(directory) })
    const session = yield* sessions.create({ location })
    return yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(
      Effect.andThen(body(session)),
      Effect.provide(locations.get(location)),
    )
  }).pipe(
    Effect.provide(
      AppNodeBuilder.build(
        LayerNode.group([Database.node, Bus.node, Session.node, SessionExecution.node, LocationServiceMap.node]),
        [
          SessionExecution.node.replace(SessionExecution.noopLayer),
          Global.node.replace(tempGlobalLayer),
          PluginSupervisor.node.replace(skillToolSupervisor),
          Image.node.replace(imagePassthrough),
          offlineModels,
          ...replacements,
        ],
      ),
    ),
  )

describe("SkillTool", () => {
  it.live("refuses a policy-blocked skill before authorization or content preparation", () =>
    tmpdirScoped().pipe(
      Effect.flatMap((tmp) =>
        inSession(
          tmp.path,
          [
            Config.node.replace(Config.testLayer()),
            Permission.node.replace(permissionLayer({ assert: () => Effect.die("Blocked skill reached authorization") })),
          ],
          (session) =>
            Effect.gen(function* () {
              const skills = yield* Skill.Service
              const tools = yield* Tool.Service
              // This path does not exist; an attempted content scan would fail the test.
              yield* skills.transform((editor) =>
                editor.add(
                  Skill.Info.make({
                    id: Skill.ID.make("private"),
                    name: Skill.Name.make("Private"),
                    path: AbsolutePath.make("/unavailable/private/SKILL.md"),
                    content: "Private instructions",
                  }),
                ),
              )
              yield* setOrganizationPolicy([{ action: "integration.use", resource: "skill:private", effect: "deny" }])
              yield* registerIntegrationPolicy({ skill: skills })
              expect(
                yield* executeTool(tools, {
                  sessionID: session.id,
                  ...toolIdentity,
                  call: { type: "tool-call", id: "call-policy-denied-skill", name: "skill", input: { id: "private" } },
                }),
              ).toEqual({ status: "error", error: { type: "tool.execution", message: "Unable to load skill private" } })
            }),
        ),
      ),
    ),
  )

  it.live("lists available skills, authorizes the selected ID, and loads model-facing content", () =>
    tmpdirScoped().pipe(
      Effect.flatMap((tmp) =>
        Effect.gen(function* () {
          const directory = path.join(tmp.path, "effect")
          const location = path.join(directory, "SKILL.md")
          const reference = path.join(directory, "reference.md")
          yield* Effect.promise(() => fs.mkdir(directory, { recursive: true }))
          yield* Effect.promise(() =>
            Promise.all([fs.writeFile(location, "unused"), fs.writeFile(reference, "reference")]),
          )

          const info: Skill.Info = {
            id: Skill.ID.make("effect"),
            name: Skill.Name.make("Effect"),
            description: "Use Effect",
            path: AbsolutePath.make(location),
            content: "# Effect\n\nGuidance",
          }
          let current = [info]
          const assertions: Permission.AssertInput[] = []
          let deny = false
          const permission = permissionLayer({
            assert: (input) =>
              Effect.sync(() => assertions.push(input)).pipe(
                Effect.andThen(
                  deny
                    ? Effect.fail(
                        new Permission.BlockedError({
                          rules: [],
                          permission: input.action,
                          resources: input.resources,
                          reason: "Blocked by Acme's policy",
                          reason: "Blocked by Acme's policy",
                        }),
                      )
                    : Effect.void,
                ),
              ),
          })
          const skills = Layer.mock(Skill.Service, {
            get: (id) => Effect.succeed(current.find((skill) => skill.id === id)),
            resolve: (id) => Effect.succeed(current.find((skill) => skill.id === id)),
            instructions: (id) => Effect.succeed(current.find((skill) => skill.id === id)?.content ?? ""),
            files: () => Effect.undefined,
            approval: (id) => Effect.succeed({ resources: [id], save: [id] }),
            list: () => Effect.succeed(current),
          })

          return yield* inSession(
            tmp.path,
            [
              Config.node.replace(Config.testLayer()),
              Permission.node.replace(permission),
              Skill.node.replace(skills),
            ],
            (session) =>
              Effect.gen(function* () {
                const sessionID = session.id
                const registry = yield* Tool.Service
                expect((yield* toolDefinitions(registry))[0]).toMatchObject({
                  name: "skill",
                  description: SkillTool.description,
                })
                expect(
                  yield* executeTool(registry, {
                    sessionID,
                    ...toolIdentity,
                    call: { type: "tool-call", id: "call-skill", name: "skill", input: { id: "effect" } },
                  }),
                ).toMatchObject({
                  status: "completed",
                  content: [{ type: "text", text: Skill.toModelOutput(info, [reference]) }],
                })
                expect(Skill.toModelOutput(info, [reference])).toContain(`Base directory for this skill: ${directory}`)
                expect(
                  yield* executeTool(registry, {
                    sessionID,
                    ...toolIdentity,
                    call: { type: "tool-call", id: "call-skill-overflow", name: "skill", input: { id: "effect" } },
                  }),
                ).toEqual({
                  status: "completed",
                  output: { directory, content: Skill.toModelOutput(info, [reference]) },
                  content: [{ type: "text", text: Skill.toModelOutput(info, [reference]) }],
                  metadata: { name: "Effect", directory },
                })
                expect(assertions).toMatchObject([
                  { sessionID, action: "skill", resources: ["effect"], save: ["effect"] },
                  { sessionID, action: "skill", resources: ["effect"], save: ["effect"] },
                ])
                expect(
                  yield* executeTool(registry, {
                    sessionID,
                    ...toolIdentity,
                    call: { type: "tool-call", id: "call-missing-skill", name: "skill", input: { id: "missing" } },
                  }),
                ).toEqual({
                  status: "error",
                  error: { type: "tool.execution", message: "Unable to load skill missing" },
                })
                deny = true
                const deniedCall = {
                  sessionID,
                  ...toolIdentity,
                  call: { type: "tool-call" as const, id: "call-denied-skill", name: "skill", input: { id: "effect" } },
                }
                expect(yield* executeTool(registry, deniedCall)).toEqual({
                  status: "error",
                  error: { type: "permission.rejected", message: "Blocked by Acme's policy" },
                })
                const denied = yield* registry.snapshot().pipe(
                  Effect.flatMap((tools) => tools.execute(deniedCall)),
                  Effect.flip,
                )
                expect(denied.message).toBe("Blocked by Acme's policy")
                deny = false
                const flat = Skill.Info.make({
                  id: Skill.ID.make("public"),
                  name: Skill.Name.make("Public"),
                  description: "Public guidance",
                  path: AbsolutePath.make(path.join(tmp.path, "public.md")),
                  content: "Public",
                })
                yield* Effect.promise(() =>
                  Promise.all([
                    fs.writeFile(flat.path, "public"),
                    fs.writeFile(path.join(tmp.path, "secret.md"), "secret"),
                  ]),
                )
                current = [flat]
                expect(
                  yield* executeTool(registry, {
                    sessionID,
                    ...toolIdentity,
                    call: { type: "tool-call", id: "call-flat-skill", name: "skill", input: { id: "public" } },
                  }),
                ).toMatchObject({
                  status: "completed",
                  content: [{ type: "text", text: Skill.toModelOutput(flat, []) }],
                })
              }),
          )
        }),
      ),
    ),
  )
})
