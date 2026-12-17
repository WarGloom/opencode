import { describe, expect, test } from "bun:test"
import Notifications from "../../../../src/feature-plugins/system/notifications"
import type { OpenCodeEvent, PermissionAsked } from "@opencode/client"
import type { AttentionNotifyOptions, Context, Route, ToastOptions } from "@opencode/plugin/tui/context"
import { EventEmitter } from "node:events"

type Session = { id: string; title: string; projectID: string; parentID?: string }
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
  const renderer = new EventEmitter()

  await Notifications.setup({
    renderer,
    ui: {
      router: { current: () => route },
      model: { current: () => ({ providerID: selected.providerID, modelID: selected.id, variant: selected.variant }) },
      toast: { show: (toast: ToastOptions) => toasts.push(toast) },
    },
    attention: {
      async notify(input: AttentionNotifyOptions) {
        notifications.push(input)
        return { ok: true, notification: true, sound: true }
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
        family: () => ["session", "subagent", "second", "nested"],
        status: (sessionID: string) => (running.has(sessionID) ? "running" : "idle"),
      },
      project: {
        get: (id: string) => (id === "project" ? { canonical: "/private/projects/demo", name: " \n" } : undefined),
      },
      job: { list: () => [] },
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
    renderer,
    emit,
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
  message: "Input needs response · demo · Demo session",
  notification: { when: "blurred" },
  sound: { name: "question", when: "always" },
}

const titledFormNotification: AttentionNotifyOptions = {
  ...formNotification,
  title: "Confirm deployment",
}

const globalFormNotification: AttentionNotifyOptions = {
  ...formNotification,
  title: "demo-mcp is requesting input",
  message: "Input needs response",
}

const permissionNotification: AttentionNotifyOptions = {
  title: "Demo session",
  message: "Permission needs input · demo",
  notification: { when: "blurred" },
  sound: { name: "permission", when: "always" },
}

const completionNotification: AttentionNotifyOptions = {
  title: "Demo session",
  message: "Session done · demo",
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

  test("notifies for form and permission requests with blurred notifications and always-on sounds", async () => {
    const harness = await setup()

    harness.emit({
      id: "event-1",
      created: 0,
      type: "form.created",
      data: { form: { ...form("form-1"), title: "Confirm deployment" } },
    })
    harness.emit({ id: "event-3", created: 0, type: "permission.asked", data: permission("permission-1") })

    expect(harness.notifications).toEqual([titledFormNotification, permissionNotification])
  })

  test("notifies for global forms once the TUI can render them", async () => {
    const harness = await setup()

    harness.emit({
      id: "event-1",
      created: 0,
      type: "form.created",
      data: { form: { ...form("form-1", "global"), title: "demo-mcp is requesting input" } },
    })

    expect(harness.notifications).toEqual([globalFormNotification])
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

    harness.emit(executionSucceeded("event-1"))
    harness.emit(executionStarted("event-2"))
    harness.emit(executionSucceeded("event-3"))

    expect(harness.notifications).toEqual([completionNotification, completionNotification])
  })

  test("uses the uncached session's startup folder and short suffix without replaying completion", async () => {
    const harness = await setup()
    const sessionID = "ses_efedcba12345Abcd1234Q7x8Z2"
    harness.emit({ ...executionStarted("start", sessionID), location: { directory: "/private/team/workspace" } })
    harness.emit({ ...executionStarted("other-start"), location: { directory: "/private/team/other" } })
    harness.emit(executionSucceeded("done", sessionID))
    harness.emit(executionSucceeded("replayed-done", sessionID))

    expect(harness.notifications.map((notice) => notice.message)).toEqual(["Session done · workspace · …Q7x8Z2"])
  })

  test("identifies an uncached form without borrowing the active session's project", async () => {
    const harness = await setup()
    const sessionID = "ses_efedcba12345Abcd1234n3P0t4"
    harness.emit({ id: "ask", created: 0, type: "form.created", data: { form: form("form-1", sessionID) } })

    expect(harness.notifications).toEqual([{ ...formNotification, message: "Input needs response · …n3P0t4" }])
  })

  test("uses the short suffix for a blank cached title and takes only the event folder on a cache miss", async () => {
    const harness = await setup()
    harness.emit(executionSucceeded("blank", "ses_efedcba12345Abcd1234m5Y7p9"))
    harness.emit({
      ...executionSucceeded("remote", "ses_efedcba12345Abcd1234r9Cm2q"),
      location: { directory: "C:\\private\\project" },
    })

    expect(harness.notifications.map((notice) => [notice.title, notice.message])).toEqual([
      [undefined, "Session done · demo · …m5Y7p9"],
      [undefined, "Session done · project · …r9Cm2q"],
    ])
  })

  test("uses sound-only notifications and subagent_done sound for subagent sessions", async () => {
    const harness = await setup()

    harness.emit({
      id: "event-1",
      created: 0,
      type: "form.created",
      data: { form: { ...form("form-1", "subagent"), title: "Questions" } },
    })
    harness.emit(executionStarted("event-2", "subagent"))
    harness.emit(executionSucceeded("event-3", "subagent"))

    expect(harness.notifications).toEqual([
      {
        title: "Questions",
        message: "Input needs response · demo · Subagent session",
        notification: false,
        sound: { name: "question", when: "always" },
      },
      {
        title: "Subagent session",
        message: "Session done · demo",
        notification: false,
        sound: { name: "subagent_done", when: "always" },
      },
    ])
  })

  test("plays done only once none of the session's direct children is running", async () => {
    const harness = await setup()
    for (const id of ["subagent", "second", "nested"]) harness.running.add(id)

    // Each running child's report wakes the session again, so it isn't done yet.
    harness.emit(executionStarted("event-1"))
    harness.emit(executionSucceeded("event-2"))
    harness.running.delete("subagent")
    harness.emit(executionStarted("event-3"))
    harness.emit(executionSucceeded("event-4"))
    expect(harness.notifications).toEqual([])

    // Once the last child is idle the session is done. The grandchild still running reports to its own parent.
    harness.running.delete("second")
    harness.emit(executionStarted("event-5"))
    harness.emit(executionSucceeded("event-6"))
    expect(harness.notifications).toEqual([completionNotification])
  })

  test("notifies session errors once and suppresses the following idle done notification", async () => {
    const harness = await setup()

    harness.emit(executionStarted("event-1"))
    harness.emit(executionFailed("event-2"))
    harness.emit(executionSucceeded("event-3"))

    expect(harness.notifications).toEqual([
      {
        title: "Demo session",
        message: "Session failed · demo",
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

    expect(harness.notifications).toEqual([{ ...completionNotification, message: "Session interrupted · demo" }])
  })
})
