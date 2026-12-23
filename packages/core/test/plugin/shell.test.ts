import { expect } from "bun:test"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
import { PluginPromise } from "@opencode/core/plugin/promise"
import { Shell } from "@opencode/core/shell"
import { Shell as ShellSchema } from "@opencode/schema/shell"
import { Deferred, Effect, Layer } from "effect"
import { testEffect } from "../lib/effect"
import { makePluginTestLayer } from "./fixture"

const known = new Map<ShellSchema.ID, ShellSchema.Info>()
let inventory: Deferred.Deferred<void> | undefined
const find = (id: ShellSchema.ID) =>
  Effect.suspend(() => {
    const info = known.get(id)
    return info ? Effect.succeed(info) : Effect.fail(new Shell.NotFoundError({ id }))
  })
const info = (id: ShellSchema.ID, input: ShellSchema.CreateInput): ShellSchema.Info => ({
  id,
  status: "running",
  command: input.command,
  cwd: input.cwd ?? "/",
  shell: "/bin/sh",
  file: "/tmp/output",
  metadata: input.metadata ?? {},
  time: { started: 1 },
})
const shellLayer = Layer.mock(Shell.Service, {
  create: (input) =>
    Effect.sync(() => {
      const created = info(ShellSchema.ID.create(), input)
      known.set(created.id, created)
      return created
    }),
  get: find,
  output: (id, input) =>
    find(id).pipe(Effect.as({ output: "tail", cursor: (input?.cursor ?? 0) + 4, size: 10, truncated: false })),
  remove: (id) => find(id).pipe(Effect.map(() => void known.delete(id))),
  handoffPrepared: () => false,
  pendingRecovery: () => inventory && Deferred.await(inventory),
})

const it = testEffect(makePluginTestLayer(undefined, undefined, [Shell.node.replace(shellLayer)]))

it.live("Promise plugins start, read and remove a shell command", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    yield* PluginPromise.fromPromise({
      id: "test.shell",
      async setup(ctx) {
        const { data } = await ctx.shell.create({ command: "watch", cwd: "/work", metadata: { owner: "test" } })
        expect((await ctx.shell.get({ id: data.id })).data).toMatchObject({
          command: "watch",
          cwd: "/work",
          status: "running",
          metadata: { owner: "test" },
        })
        expect((await ctx.shell.output({ id: data.id, cursor: 2, limit: 4 })).data).toMatchObject({ cursor: 6, size: 10 })
        await ctx.shell.remove({ id: data.id })
        await expect(ctx.shell.get({ id: data.id })).rejects.toMatchObject({ _tag: "Shell.NotFoundError" })
        await ctx.shell.remove({ id: data.id })
      },
    }).effect(yield* PluginHost.make(plugins, "test"))
  }),
)

it.live("a plugin read waits for the daemon's inventory instead of reporting a running command as gone", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const recovered = yield* Deferred.make<void>()
    inventory = recovered
    yield* Effect.addFinalizer(() => Effect.sync(() => (inventory = undefined)))
    const id = ShellSchema.ID.create()
    yield* PluginPromise.fromPromise({
      id: "test.shell-recovery",
      async setup(ctx) {
        let settled = false
        const reading = ctx.shell.get({ id }).finally(() => (settled = true))
        // A command that this server started answers while the inventory is still pending.
        const started = await ctx.shell.create({ command: "new" })
        expect((await ctx.shell.get({ id: started.data.id })).data.id).toBe(started.data.id)
        expect(settled).toBe(false)
        known.set(id, info(id, { command: "inherited" }))
        Deferred.doneUnsafe(recovered, Effect.void)
        expect((await reading).data.command).toBe("inherited")
      },
    }).effect(yield* PluginHost.make(plugins, "test"))
  }),
)
