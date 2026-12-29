import { expect } from "bun:test"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
import { PluginPromise } from "@opencode/core/plugin/promise"
import { Job } from "@opencode/core/job"
import { Location } from "@opencode/core/location"
import { Session } from "@opencode/core/session"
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
  stop: (id, reason) =>
    find(id).pipe(
      Effect.map((current) => {
        const stopped: ShellSchema.Info = { ...current, status: reason, time: { ...current.time, completed: 2 } }
        known.set(id, stopped)
        return stopped
      }),
    ),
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

it.live("tracks shells with safe labels, handles fast exits, and releases quietly on remove", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const location = yield* Location.Service
    const sessions = yield* Session.Service
    const jobs = yield* Job.Service
    const session = yield* sessions.create({ location: { directory: location.directory } })
    const settled: string[] = []
    yield* Effect.acquireRelease(
      jobs.onSettled((item) => Effect.sync(() => void settled.push(item.id))),
      (unsubscribe) => unsubscribe,
    )
    const normalID = ShellSchema.ID.create()
    known.set(normalID, info(normalID, { command: "normal shell" }))
    yield* jobs.start({
      id: normalID,
      type: "shell",
      title: "normal shell",
      recovery: { kind: "shell", sessionID: session.id, shellID: normalID, command: "normal shell" },
      background: true,
      run: Effect.never,
    })

    yield* PluginPromise.fromPromise({
      id: "test.shell-track",
      async setup(ctx) {
        const { data: live } = await ctx.shell.create({
          command: "SECRET=token run-monitor --raw",
          metadata: { tag: "a" },
        })
        await ctx.shell.track({ id: live.id, sessionID: session.id, label: "watch build" })
        // Idempotent re-track must keep the single durable row.
        await ctx.shell.track({ id: live.id, sessionID: session.id, label: "watch build" })
        const pendingBefore = await Effect.runPromise(jobs.pendingBackground)
        const trackedRows = pendingBefore.filter((row) => row.id === live.id)
        expect(trackedRows).toHaveLength(1)
        const listed = (await Effect.runPromise(jobs.backgroundJobs)).find((item) => item.id === live.id)
        expect(listed).toMatchObject({ kind: "shell", sessionID: session.id, title: "watch build", command: "watch build" })
        expect(JSON.stringify(listed)).not.toContain("SECRET=token")

        await ctx.shell.remove({ id: live.id })
        expect((await Effect.runPromise(jobs.unacknowledgedBackground)).some((item) => item.id === live.id)).toBe(false)
        expect((await Effect.runPromise(jobs.pendingBackground)).some((item) => item.id === live.id)).toBe(false)
        expect(settled).toContain(live.id)

        // Fast exit: shell already exited before track, then disappears before remove.
        const { data: fast } = await ctx.shell.create({ command: "echo done" })
        known.set(fast.id as ShellSchema.ID, {
          ...known.get(fast.id as ShellSchema.ID)!,
          status: "exited",
          exit: 0,
          time: { started: 1, completed: 2 },
        })
        await ctx.shell.track({ id: fast.id, sessionID: session.id, label: "fast check" })
        expect((await Effect.runPromise(jobs.unacknowledgedBackground)).some((item) => item.id === fast.id)).toBe(true)
        known.delete(fast.id as ShellSchema.ID)
        await ctx.shell.remove({ id: fast.id })
        expect((await Effect.runPromise(jobs.unacknowledgedBackground)).some((item) => item.id === fast.id)).toBe(false)
        expect(settled).toContain(fast.id)

        // Normal non-managed shell jobs remain untouched by ctx.shell.remove.
        await ctx.shell.remove({ id: normalID })
        expect((await Effect.runPromise(jobs.unacknowledgedBackground)).some((item) => item.id === normalID)).toBe(true)
      },
    }).effect(yield* PluginHost.make(plugins, "test"))
    yield* jobs.cancel(normalID, { quiet: true })
  }),
)

it.live("native cancellation stops and removes running or just-exited tracked shells so stale re-tracks fail", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const location = yield* Location.Service
    const sessions = yield* Session.Service
    const jobs = yield* Job.Service
    const session = yield* sessions.create({ location: { directory: location.directory } })

    yield* PluginPromise.fromPromise({
      id: "test.shell-track-cancel",
      async setup(ctx) {
        const { data: running } = await ctx.shell.create({ command: "sleep 60" })
        await ctx.shell.track({ id: running.id, sessionID: session.id, label: "running watch" })
        await Effect.runPromise(jobs.cancel(running.id, { quiet: true }))
        expect((await Effect.runPromise(jobs.pendingBackground)).some((row) => row.id === running.id)).toBe(false)
        await expect(ctx.shell.get({ id: running.id })).rejects.toMatchObject({ _tag: "Shell.NotFoundError" })
        await expect(
          ctx.shell.track({ id: running.id, sessionID: session.id, label: "running watch" }),
        ).rejects.toMatchObject({ _tag: "Shell.NotFoundError" })

        const { data: exited } = await ctx.shell.create({ command: "echo done" })
        known.set(exited.id as ShellSchema.ID, {
          ...known.get(exited.id as ShellSchema.ID)!,
          status: "exited",
          exit: 0,
          time: { started: 1, completed: 2 },
        })
        await ctx.shell.track({ id: exited.id, sessionID: session.id, label: "exited watch" })
        await Effect.runPromise(jobs.cancelManagedShells(session.id))
        expect((await Effect.runPromise(jobs.pendingBackground)).some((row) => row.id === exited.id)).toBe(false)
        await expect(ctx.shell.get({ id: exited.id })).rejects.toMatchObject({ _tag: "Shell.NotFoundError" })
        await expect(
          ctx.shell.track({ id: exited.id, sessionID: session.id, label: "exited watch" }),
        ).rejects.toMatchObject({ _tag: "Shell.NotFoundError" })
      },
    }).effect(yield* PluginHost.make(plugins, "test"))
  }),
)
