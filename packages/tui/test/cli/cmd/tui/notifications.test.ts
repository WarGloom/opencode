import { describe, expect, test } from "bun:test"
import Notifications from "../../../../src/feature-plugins/system/notifications"
import { createTuiAttention } from "../../../../src/attention"
import type { LocationRef, OpenCodeEvent, PermissionAsked } from "@opencode/client"
import type { AttentionNotifyOptions, Context, Route, ToastOptions } from "@opencode/plugin/tui/context"
import { EventEmitter } from "node:events"

type Session = { id: string; title: string; projectID: string; location: LocationRef; parentID?: string }
type Model = Extract<OpenCodeEvent, { type: "session.step.started" }>["data"]["model"]
const astra = { providerID: "openai", id: "gpt-6.3-astra" } satisfies Model

async function setup(route: Route = { type: "session", sessionID: "session" }, selected: Model = astra) {
  const notifications: AttentionNotifyOptions[] = []
  const toasts: ToastOptions[] = []
  const handlers = new Map<OpenCodeEvent["type"], ((event: OpenCodeEvent) => void)[]>()
  const session = (id: string, title: string, parentID?: string): Session => ({
    id,
    title,
    projectID: "project",
    location: { directory: "/private/projects/demo" },
    ...(parentID && { parentID }),
  })
  const sessions: Record<string, Session> = {
    session: session("session", "\u001b[32mDemo\u001b[0m\n session\u202e"),
    ses_efedcba12345Abcd1234m5Y7p9: session("ses_efedcba12345Abcd1234m5Y7p9", "\u001b[0m \n\t"),
    subagent: session("subagent", "Subagent session", "session"),
    second: session("second", "Second subagent session", "session"),
    nested: session("nested", "Nested subagent session", "subagent"),
    abort: session("abort", "Abort session"),
    timeout: session("timeout", "Timeout session"),
  }
  const running = new Set<string>()
  const jobs: Array<{ kind: "subagent"; status: "running" }> = []
  const tabs: Array<{ sessionID: string; title?: string }> = []
  const metadata: Record<string, Session> = {}
  const reads: Array<Promise<void>> = []
  const delivered: Array<{ title?: string; message: string }> = []
  const played: number[] = []
  const renderer = Object.assign(new EventEmitter(), {
    isDestroyed: false,
    triggerNotification(message: string, title?: string) {
      delivered.push({ title, message })
      return true
    },
  })
  const attention = createTuiAttention({
    renderer,
    config: { attention: { notifications: true, sound: true, volume: 0.4, sound_pack: "opencode.default", sounds: {} } },
    audio: {
      async loadSoundFile() {
        return 1
      },
      play(sound) {
        played.push(sound)
        return sound
      },
    },
  })
  const effects: Array<ReturnType<typeof attention.notify>> = []

  await Notifications.setup({
    renderer,
    ui: {
      router: { current: () => route },
      tabs: { list: () => tabs },
      model: { current: () => ({ providerID: selected.providerID, modelID: selected.id, variant: selected.variant }) },
      toast: { show: (toast: ToastOptions) => toasts.push(toast) },
    },
    attention: {
      notify(input: AttentionNotifyOptions) {
        notifications.push(input)
        const effect = attention.notify(input)
        effects.push(effect)
        return effect
      },
    },
    data: {
      on: <Type extends OpenCodeEvent["type"]>(
        type: Type,
        handler: (event: Extract<OpenCodeEvent, { type: Type }>) => void,
      ) => {
        const list = handlers.get(type) ?? []
        const wrapped = handler as (event: OpenCodeEvent) => void
        list.push(wrapped)
        handlers.set(type, list)
        return () => {
          handlers.set(
            type,
            (handlers.get(type) ?? []).filter((item) => item !== wrapped),
          )
        }
      },
      session: {
        get: (sessionID: string) => sessions[sessionID],
        sync(sessionID: string) {
          const read = Promise.resolve().then(() => {
            if (metadata[sessionID]) sessions[sessionID] = metadata[sessionID]
          })
          reads.push(read)
          return read
        },
        family: (id: string) => (id === "session" ? ["session", "subagent", "second", "nested"] : []),
        status: (sessionID: string) => (running.has(sessionID) ? "running" : "idle"),
      },
      project: {
        get: (id: string) => (id === "project" ? { canonical: "/private/projects/demo", name: " \n" } : undefined),
      },
      job: { list: (id: string) => (id === "session" ? jobs : []) },
    },
  } as unknown as Context)

  const emit = (event: OpenCodeEvent) => {
    for (const handler of handlers.get(event.type) ?? []) handler(event)
  }
  let seq = 0
  return {
    notifications,
    toasts,
    running,
    jobs,
    renderer,
    delivered,
    played,
    tabs,
    metadata,
    reads,
    emit,
    async settle() {
      await Promise.all(reads)
      await Promise.all(effects)
    },
    publish(event: Extract<OpenCodeEvent, { durable: { version: 1 } }>) {
      emit({ ...event, durable: { ...event.durable, seq: ++seq } })
    },
  }
}

function form(id: string, sessionID = "session"): Extract<OpenCodeEvent, { type: "form.created" }>["data"]["form"] {
  return {
    id,
    sessionID,
    title: "Input requested",
    fields: [{ key: "authorization", type: "external", url: "https://example.com" }],
  }
}

function permission(id: string, sessionID = "session"): PermissionAsked["data"] {
  return {
    id,
    sessionID,
    action: "edit",
    resources: [],
    metadata: {},
    save: [],
  }
}

function durable(sessionID: string): { aggregateID: string; seq: number; version: 1 } {
  return { aggregateID: sessionID, seq: 0, version: 1 }
}

function executionStarted(
  id: string,
  sessionID = "session",
): Extract<OpenCodeEvent, { type: "session.execution.started" }> {
  return {
    id,
    created: 0,
    type: "session.execution.started",
    durable: durable(sessionID),
    data: { sessionID },
  }
}

function executionSucceeded(
  id: string,
  sessionID = "session",
): Extract<OpenCodeEvent, { type: "session.execution.succeeded" }> {
  return {
    id,
    created: 0,
    type: "session.execution.succeeded",
    durable: durable(sessionID),
    data: { sessionID },
  }
}

function executionFailed(
  id: string,
  sessionID = "session",
): Extract<OpenCodeEvent, { type: "session.execution.failed" }> {
  return {
    id,
    created: 0,
    type: "session.execution.failed",
    durable: durable(sessionID),
    data: {
      sessionID,
      error: { type: "unknown", message: "boom" },
    },
  }
}

function measuredStep(
  harness: Awaited<ReturnType<typeof setup>>,
  options: { readonly input?: number; readonly model?: Model; readonly sessionID?: string } = {},
) {
  const { input = 250_000, model = astra, sessionID = "session" } = options
  const event = { created: 0, durable: durable(sessionID) }
  const data = { sessionID, assistantMessageID: "assistant" }
  harness.publish({
    ...event,
    id: "step-start",
    type: "session.step.started",
    data: { ...data, model, agent: "build", started: 0 },
  })
  harness.publish({
    ...event,
    id: "step-end",
    type: "session.step.ended",
    data: {
      ...data,
      finish: "stop",
      cost: 0,
      tokens: {
        input: input ? input - 150_000 : 0,
        output: 12_000,
        reasoning: 1_000,
        cache: { read: input ? 120_000 : 0, write: input ? 30_000 : 0 },
      },
    },
  })
}

const formNotification: AttentionNotifyOptions = {
  title: "Input requested",
  message: "Input needs response · Demo session · demo",
  notification: { when: "blurred" },
  sound: { name: "question", when: "always" },
}

const titledFormNotification: AttentionNotifyOptions = {
  ...formNotification,
  title: "Confirm deployment",
}

const permissionNotification: AttentionNotifyOptions = {
  title: "Demo session",
  message: "Permission needs input · Demo session · demo",
  notification: { when: "blurred" },
  sound: { name: "permission", when: "always" },
}

const completionNotification: AttentionNotifyOptions = {
  title: "Demo session",
  message: "Session done · Demo session · demo",
  notification: { when: "blurred" },
  sound: { name: "done", when: "always" },
}

describe("internal notifications TUI plugin", () => {
  test.each([
    { input: 249_999, count: 0 },
    { input: 250_000, count: 1 },
  ])(
    "suggests compaction only at successful idle with at least 250k measured input ($input)",
    async ({ input, count }) => {
      const harness = await setup()
      harness.publish(executionStarted("started"))
      measuredStep(harness, { input })
      expect(harness.toasts).toHaveLength(0)
      harness.publish(executionSucceeded("succeeded"))
      expect(harness.toasts).toHaveLength(count)
      if (count) expect(harness.toasts[0]).toMatchObject({ sessionID: "session", variant: "info" })
    },
  )

  test("suggests compaction when the server reports default and the TUI omits the variant", async () => {
    const harness = await setup()
    harness.publish(executionStarted("started"))
    measuredStep(harness, { model: { ...astra, variant: "default" } })
    harness.publish(executionSucceeded("succeeded"))
    expect(harness.toasts).toHaveLength(1)
  })

  test.each([
    { boundary: "session.compaction.ended", count: 2 },
    { boundary: "session.revert.committed", count: 1 },
  ] as const)("keeps one reminder across turns and expects $count after $boundary", async ({ boundary, count }) => {
    const harness = await setup()
    for (const turn of ["first", "second"]) {
      harness.publish(executionStarted(turn))
      measuredStep(harness, { input: 300_000 })
      harness.publish(executionSucceeded(`${turn}-done`))
    }
    expect(harness.toasts).toHaveLength(1)

    const event = { id: "boundary", created: 0, durable: durable("session") }
    harness.publish(
      boundary === "session.compaction.ended"
        ? {
            ...event,
            type: boundary,
            data: { sessionID: "session", reason: "manual", text: "Summary", model: astra },
          }
        : { ...event, type: boundary, data: { sessionID: "session", to: "earlier-message" } },
    )
    harness.publish(executionStarted("after-boundary"))
    harness.publish(executionSucceeded("no-new-measurement"))
    expect(harness.toasts).toHaveLength(1)
    harness.publish(executionStarted("new-measurement"))
    measuredStep(harness)
    harness.publish(executionSucceeded("new-measurement-done"))
    expect(harness.toasts).toHaveLength(count)
  })

  test.each([
    { name: "fast Astra", model: { ...astra, id: "gpt-6.3-astra-fast" } },
    { name: "healthcare Astra", model: { ...astra, id: "gpt-6.3-astra-healthcare" } },
    { name: "another provider", model: { ...astra, providerID: "opencode" } },
    { name: "changed selection", selected: { ...astra, id: "gpt-6.3-sol" } },
    { name: "changed variant", selected: { ...astra, variant: "persistent" } },
    { name: "another visible tab", route: { type: "session", sessionID: "other" } },
    { name: "a subagent", sessionID: "subagent" },
    { name: "a running descendant", running: "nested" },
    { name: "an unfocused terminal", blurred: true },
    { name: "an unattached execution", observedStart: false },
  ] satisfies readonly {
    readonly name: string
    readonly model?: Model
    readonly selected?: Model
    readonly route?: Route
    readonly sessionID?: string
    readonly running?: string
    readonly blurred?: boolean
    readonly observedStart?: boolean
  }[])(
    "does not suggest compaction for $name",
    async ({ model, selected, route, sessionID = "session", running, blurred, observedStart }) => {
      const harness = await setup(route ?? { type: "session", sessionID }, selected ?? model)
      if (running) harness.running.add(running)
      if (blurred) harness.renderer.emit("blur")
      if (observedStart !== false) harness.publish(executionStarted("started", sessionID))
      measuredStep(harness, { model, sessionID })
      harness.publish(executionSucceeded("succeeded", sessionID))
      expect(harness.toasts).toEqual([])
    },
  )

  test("discards earlier usage when the last step has no measured input", async () => {
    const harness = await setup()
    harness.publish(executionStarted("started"))
    measuredStep(harness)
    measuredStep(harness, { input: 0 })
    harness.publish(executionSucceeded("succeeded"))
    expect(harness.toasts).toEqual([])
  })

  test.each(["session.execution.failed", "session.execution.interrupted"] as const)(
    "does not carry measured usage past %s",
    async (end) => {
      const harness = await setup()
      harness.publish(executionStarted("started"))
      measuredStep(harness)
      harness.publish(
        end === "session.execution.failed"
          ? executionFailed("failed")
          : {
              id: "interrupted",
              created: 0,
              type: end,
              durable: durable("session"),
              data: { sessionID: "session", reason: "user" },
            },
      )
      harness.publish(executionSucceeded("late-success"))
      expect(harness.toasts.filter((toast) => toast.variant === "info")).toEqual([])
    },
  )

  test("shows execution failures as session-scoped toasts without needing an assistant message", async () => {
    const harness = await setup()
    harness.emit(executionStarted("started"))
    harness.emit(executionFailed("failed"))
    harness.emit(executionFailed("duplicate"))
    expect(harness.toasts).toEqual([
      { sessionID: "session", title: "Session failed", message: "boom", variant: "error" },
    ])
    harness.emit(executionStarted("retry"))
    harness.emit(executionFailed("failed-again"))
    expect(harness.toasts).toHaveLength(2)

    harness.emit(executionStarted("free-limit"))
    harness.emit({
      id: "free-limit-failed",
      created: 0,
      type: "session.execution.failed",
      data: {
        sessionID: "session",
        error: { type: "provider.free-limit", message: "Free usage limit reached." },
      },
    } as OpenCodeEvent)
    expect(harness.toasts).toHaveLength(2)
    expect(harness.notifications).toHaveLength(2)

    harness.emit(executionStarted("go-limit"))
    harness.emit({
      id: "go-limit-failed",
      created: 0,
      type: "session.execution.failed",
      data: {
        sessionID: "session",
        error: { type: "provider.go-limit", message: "OpenCode Go usage limit reached." },
      },
    } as OpenCodeEvent)
    expect(harness.toasts).toHaveLength(2)
    expect(harness.notifications).toHaveLength(2)

    harness.emit(executionStarted("go-access"))
    harness.emit({
      id: "go-access-failed",
      created: 0,
      type: "session.execution.failed",
      data: {
        sessionID: "session",
        error: { type: "provider.go-access", message: "OpenCode Go has ended." },
      },
    } as OpenCodeEvent)
    expect(harness.toasts).toHaveLength(2)
    expect(harness.notifications).toHaveLength(2)
  })

  test.each<Route>([{ type: "home" }, { type: "session", sessionID: "other" }])(
    "leaves routing of other sessions' failures to the session-scoped toast (%j)",
    async (route) => {
      const harness = await setup(route)
      harness.emit(executionFailed("failed"))
      expect(harness.toasts).toEqual([
        { sessionID: "session", title: "Session failed", message: "boom", variant: "error" },
      ])
      expect(harness.notifications).toHaveLength(1)
    },
  )

  test("notifies for main-session forms and permissions through the blurred renderer and sound", async () => {
    const harness = await setup()
    harness.renderer.emit("blur")

    harness.emit({
      id: "event-1",
      created: 0,
      type: "form.created",
      data: { form: { ...form("form-1"), title: "Confirm deployment" } },
    })
    harness.emit({ id: "event-3", created: 0, type: "permission.asked", data: permission("permission-1") })
    await harness.settle()

    expect(harness.notifications).toEqual([titledFormNotification, permissionNotification])
    expect(harness.delivered).toEqual([
      { title: "Confirm deployment", message: "Input needs response · Demo session · demo" },
      { title: "Demo session", message: "Permission needs input · Demo session · demo" },
    ])
    expect(harness.played).toHaveLength(2)
  })

  test("does not alert for an unowned global form", async () => {
    const harness = await setup()
    harness.renderer.emit("blur")

    harness.emit({
      id: "event-1",
      created: 0,
      type: "form.created",
      data: { form: { ...form("form-1", "global"), title: "demo-mcp is requesting input" } },
    })

    await harness.settle()
    expect(harness.delivered).toEqual([])
    expect(harness.played).toEqual([])
  })

  test("dedupes pending forms and permissions until they are resolved", async () => {
    const harness = await setup()

    harness.emit({ id: "event-1", created: 0, type: "form.created", data: { form: form("form-1") } })
    harness.emit({ id: "event-2", created: 0, type: "form.created", data: { form: form("form-1") } })
    harness.emit({
      id: "event-3",
      created: 0,
      type: "form.cancelled",
      data: { sessionID: "session", id: "form-1" },
    })
    harness.emit({ id: "event-4", created: 0, type: "form.created", data: { form: form("form-1") } })

    harness.emit({ id: "event-9", created: 0, type: "permission.asked", data: permission("permission-1") })
    harness.emit({ id: "event-10", created: 0, type: "permission.asked", data: permission("permission-1") })
    harness.emit({
      id: "event-11",
      created: 0,
      type: "permission.replied",
      data: { sessionID: "session", requestID: "permission-1", reply: "once" },
    })
    harness.emit({ id: "event-12", created: 0, type: "permission.asked", data: permission("permission-1") })

    expect(harness.notifications).toEqual([
      formNotification,
      formNotification,
      permissionNotification,
      permissionNotification,
    ])
  })

  test("notifies for terminal lifecycle events even when attached after execution started", async () => {
    const harness = await setup()

    harness.renderer.emit("focus")
    harness.emit(executionSucceeded("event-1"))
    harness.emit(executionStarted("event-2"))
    harness.renderer.emit("blur")
    harness.emit(executionSucceeded("event-3"))
    await harness.settle()

    expect(harness.notifications).toEqual([completionNotification, completionNotification])
    expect(harness.delivered).toEqual([{ title: "Demo session", message: "Session done · Demo session · demo" }])
    expect(harness.played).toHaveLength(2)
  })

  test("recovers the exact title of a cold inactive tab with a single metadata read", async () => {
    const harness = await setup()
    const id = "ses_efedcba12345Abcd1234Q7x8Z2"
    harness.renderer.emit("blur")
    harness.tabs.push({ sessionID: id, title: "…Q7x8Z2" })
    harness.metadata[id] = {
      id,
      title: "Review release notes",
      projectID: "remote-project",
      location: { directory: "/private/worktrees/release-notes", workspaceID: "wrk_release" },
    }
    const done = { ...executionSucceeded("done", id), durable: { ...durable(id), seq: 6 } }
    harness.emit(done)
    harness.emit(done)
    await harness.settle()

    expect(harness.delivered).toEqual([
      { title: "Review release notes", message: "Session done · Review release notes · release-notes" },
    ])
    expect(harness.reads).toHaveLength(1)
    expect(harness.played).toHaveLength(1)
  })

  test("does not infer main ownership from the startup location", async () => {
    const harness = await setup()
    const sessionID = "ses_efedcba12345Abcd1234Q7x8Z2"
    harness.emit({ ...executionStarted("start", sessionID), location: { directory: "/private/team/workspace" } })
    harness.emit({ ...executionStarted("other-start"), location: { directory: "/private/team/other" } })
    harness.emit(executionSucceeded("done", sessionID))
    harness.emit(executionSucceeded("replayed-done", sessionID))

    expect(harness.notifications).toEqual([])
    expect(harness.reads).toHaveLength(0)
  })

  test("uses a matching persisted tab title only after metadata confirms main ownership", async () => {
    const harness = await setup()
    const id = "ses_efedcba12345Abcd1234Q7x8Z2"
    harness.renderer.emit("blur")
    harness.tabs.push({ sessionID: "session", title: "Active tab" }, { sessionID: id, title: "Review release notes" })
    harness.metadata[id] = { id, title: "", projectID: "other", location: { directory: "/" } }
    harness.emit(executionSucceeded("done", id))
    expect(harness.delivered).toEqual([])
    await harness.settle()

    expect(harness.delivered).toEqual([
      { title: "Review release notes", message: "Session done · Review release notes" },
    ])
    expect(harness.reads).toHaveLength(1)
  })

  test("uses project or event folder for a verified main session with no readable title", async () => {
    const harness = await setup()
    harness.renderer.emit("blur")
    harness.emit(executionSucceeded("blank", "ses_efedcba12345Abcd1234m5Y7p9"))
    const remote = "ses_efedcba12345Abcd1234r9Cm2q"
    harness.tabs.push({ sessionID: remote })
    harness.metadata[remote] = { id: remote, title: "", projectID: "other", location: { directory: "/" } }
    harness.emit({
      ...executionSucceeded("remote", remote),
      location: { directory: "C:\\private\\project" },
    })
    harness.emit(executionSucceeded("unknown", "ses_efedcba12345Abcd1234n3P0t4"))
    await harness.settle()

    expect(harness.delivered).toEqual([
      { title: "demo", message: "Session done · demo" },
      { title: "project", message: "Session done · project" },
    ])
  })

  test.each(["subagent", "nested", "cold-child", "unknown", "unresolved-tab", "unresolved-current"])(
    "keeps %s attention silent",
    async (id) => {
      const harness = await setup(id === "unresolved-current" ? { type: "session", sessionID: id } : undefined)
      const location = { directory: "/private/other/worktree", workspaceID: "wrk_other" }
      harness.renderer.emit("blur")
      if (id === "cold-child" || id === "unresolved-tab") harness.tabs.push({ sessionID: id, title: "Saved tab" })
      if (id === "cold-child") {
        harness.metadata[id] = { id, title: "Nested child", projectID: "other", location, parentID: "subagent" }
      }

      harness.emit({ id: "form", created: 0, type: "form.created", location, data: { form: form("form-1", id) } })
      harness.emit({ id: "ask", created: 0, type: "permission.asked", location, data: permission("permission-1", id) })
      await harness.settle()
      harness.publish({ ...executionSucceeded("done", id), location })
      await harness.settle()
      harness.publish(executionStarted("restart", id))
      harness.publish({ ...executionFailed("failure", id), location })
      await harness.settle()
      harness.publish(executionStarted("interrupt-start", id))
      harness.publish({
        id: "interrupt",
        created: 0,
        type: "session.execution.interrupted",
        location,
        durable: durable(id),
        data: { sessionID: id, reason: "user" },
      })
      await harness.settle()

      expect(harness.delivered).toEqual([])
      expect(harness.played).toEqual([])
      expect(harness.toasts).toEqual([])
    },
  )

  test("alerts for main completion only once descendants and subagent jobs stop running", async () => {
    const harness = await setup()
    harness.renderer.emit("blur")
    harness.running.add("nested")

    harness.emit(executionStarted("event-1"))
    harness.emit(executionSucceeded("event-2"))
    harness.running.delete("nested")
    harness.jobs.push({ kind: "subagent", status: "running" })
    harness.emit(executionStarted("event-3"))
    harness.emit(executionSucceeded("event-4"))
    expect(harness.notifications).toEqual([])

    harness.jobs.pop()
    harness.emit(executionStarted("event-5"))
    harness.emit(executionSucceeded("event-6"))
    await harness.settle()
    expect(harness.delivered).toEqual([{ title: "Demo session", message: "Session done · Demo session · demo" }])
    expect(harness.played).toHaveLength(1)
  })

  test("notifies session errors once and suppresses the following idle done notification", async () => {
    const harness = await setup()

    harness.emit(executionStarted("event-1"))
    harness.emit(executionFailed("event-2"))
    harness.emit(executionSucceeded("event-3"))

    expect(harness.notifications).toEqual([
      {
        title: "Demo session",
        message: "Session failed · Demo session · demo",
        notification: { when: "blurred" },
        sound: { name: "error", when: "always" },
      },
    ])
  })

  test("identifies an interruption without reporting success", async () => {
    const harness = await setup()
    harness.publish({
      id: "interrupted",
      created: 0,
      type: "session.execution.interrupted",
      durable: durable("session"),
      data: { sessionID: "session", reason: "user" },
    })

    expect(harness.notifications).toEqual([
      { ...completionNotification, message: "Session interrupted · Demo session · demo" },
    ])
  })
})
