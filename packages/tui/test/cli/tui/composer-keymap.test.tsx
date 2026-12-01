/** @jsxImportSource @opentui/solid */
import { testRender } from "@opentui/solid"
import { afterAll, afterEach, expect, setSystemTime, test } from "bun:test"
import { createEffect, createSignal, onMount, Show } from "solid-js"
import type { JobInfo } from "@opencode/client"
import { ConfigProvider } from "../../../src/config"
import type { TuiKeybind } from "../../../src/config/keybind"
import { ClientProvider } from "../../../src/context/client"
import { DataProvider, useData } from "../../../src/context/data"
import { Keymap } from "../../../src/context/keymap"
import { LocationProvider } from "../../../src/context/location"
import { RouteProvider, useRoute } from "../../../src/context/route"
import { TuiAppProvider } from "../../../src/context/runtime"
import { StorageProvider } from "../../../src/context/storage"
import { ThemeProvider } from "../../../src/context/theme"
import { Composer } from "../../../src/routes/session/composer"
import { WaitingJobs } from "../../../src/routes/session/waiting-jobs"
import { DialogProvider } from "../../../src/ui/dialog"
import { ToastProvider } from "../../../src/ui/toast"
import { tmpdir } from "../../fixture/fixture"
import { createApi, createEventStream, createFetch, directory, json } from "../../fixture/tui-client"
import { TestTuiContexts } from "../../fixture/tui-environment"
import { createTuiResolvedConfig } from "../../fixture/tui-runtime"

const sessions = {
  parent: session("parent", "Parent"),
  "child-a": { ...session("child-a", "First", "parent"), model: { id: "sonnet", providerID: "anthropic", variant: "high" } },
  "child-b": session("child-b", "Second", "parent"),
  "child-c": session("child-c", "Third", "parent"),
}

const state = await tmpdir()
afterAll(() => state[Symbol.asyncDispose]())
afterEach(() => setSystemTime())

const shells = [shell("sh-a", "bun test"), shell("sh-b", "bun dev"), shell("sh-c", "python3 - <<'PY'\nimport json")]

async function renderComposer(
  defaultTab: "subagents" | "shell",
  keybinds: Partial<TuiKeybind.Keybinds>,
  options: {
    readonly focusedTextarea?: boolean
    readonly open?: () => boolean
    readonly mode?: "light" | "dark"
    readonly jobs?: JobInfo[]
    readonly waiting?: boolean
  } = {},
) {
  const events = createEventStream()
  const [waitingSession, setWaitingSession] = createSignal("parent")
  const interrupted: string[] = []
  const removed: string[] = []
  const viewed: string[] = []
  const messageReads: string[] = []
  const ready = Promise.withResolvers<ReturnType<typeof useData>>()
  const switched = Promise.withResolvers<void>()
  let closed = 0
  let listReads = 0
  let dispatch!: ReturnType<typeof Keymap.use>["dispatch"]
  let route!: ReturnType<typeof useRoute>
  const calls = createFetch((url, request) => {
    const location = { directory, project: { id: "proj_test", directory } }
    if (url.pathname === "/api/provider") return json({ location, data: [{ id: "anthropic", name: "Anthropic" }] })
    if (url.pathname === "/api/model") return json({ location, data: [
      { id: "sonnet", providerID: "anthropic", name: "Claude Sonnet", variants: [], limit: { context: 200_000, output: 16_000 } },
      { id: "opus", providerID: "anthropic", name: "Claude Opus", variants: [], limit: { context: 200_000, output: 16_000 } },
      { id: "mystery", providerID: "anthropic", name: "Mystery", variants: [], limit: { context: 0, output: 0 } },
    ] })
    if (url.pathname === "/api/session/active")
      return json({ data: { "child-a": { type: "running" }, "child-b": { type: "running" } } })
    if (url.pathname === "/api/experimental/job") return json({ data: options.jobs ?? [] })
    const messageSessionID = url.pathname.match(/^\/api\/session\/([^/]+)\/message$/)?.[1]
    if (messageSessionID) {
      messageReads.push(messageSessionID)
      return json({ data: [], cursor: {} })
    }
    const sessionID = url.pathname.match(/^\/api\/session\/([^/]+)$/)?.[1]
    if (sessionID && sessionID in sessions) return json({ data: sessions[sessionID as keyof typeof sessions] })
    const interruptID = url.pathname.match(/^\/api\/session\/([^/]+)\/interrupt$/)?.[1]
    if (interruptID && request.method === "POST") {
      interrupted.push(interruptID)
      return new Response(null, { status: 204 })
    }
    if (url.pathname === "/api/shell" && request.method === "GET") {
      const requestDirectory = url.searchParams.get("location[directory]") ?? directory
      return json({
        location: { directory: requestDirectory, project: { id: "proj_test", directory: requestDirectory } },
        data: shells,
      })
    }
    const shellID = url.pathname.match(/^\/api\/shell\/([^/]+)$/)?.[1]
    if (shellID && request.method === "GET") {
      viewed.push(shellID)
      return json({ location: { directory }, data: shells.find((shell) => shell.id === shellID) })
    }
    if (url.pathname.endsWith("/output")) {
      return json({ location: { directory }, data: { output: "", cursor: 0, size: 0, truncated: false } })
    }
    if (shellID && request.method === "DELETE") {
      removed.push(shellID)
      return new Response(null, { status: 204 })
    }
  }, events)

  function Content() {
    const data = useData()
    const list = data.session.list
    data.session.list = () => {
      listReads++
      return list()
    }
    route = useRoute()
    dispatch = Keymap.use().dispatch
    createEffect(() => {
      if (data.session.get("child-a")?.model?.id === "opus") switched.resolve()
    })
    onMount(() => {
      void Promise.all([
        data.session.sync("parent"),
        data.session.sync("child-a"),
        data.session.sync("child-b"),
        data.session.sync("child-c"),
        data.location.sync({ directory }),
        data.shell.sync(),
        data.job.sync("parent"),
      ])
        .then(() => wait(() => data.session.status("child-a") === "running"))
        .then(() => ready.resolve(data), ready.reject)
    })
    return (
      <>
        <Show when={options.waiting}>
          <WaitingJobs sessionID={waitingSession()} />
        </Show>
        {options.focusedTextarea && <textarea focused={true} initialValue="draft" />}
        {/* Mirrors the app, which keys the session route by sessionID and remounts it on navigation. */}
        <Show when={route.data.type === "session" ? route.data.sessionID : undefined} keyed>
          {(sessionID) => (
            <Composer sessionID={sessionID} open={options.open?.() ?? true} defaultTab={defaultTab} onClose={() => closed++} />
          )}
        </Show>
      </>
    )
  }

  function AppExit() {
    Keymap.createLayer(() => ({
      mode: "global",
      commands: [{ id: "app.exit", title: "Exit", group: "System", run: () => {} }],
    }))
    Keymap.createLayer(() => ({ bindings: ["app.exit"] }))
    return null
  }

  const app = await testRender(
    () => (
      <TestTuiContexts directory={directory} paths={{ state: state.path, home: state.path }}>
        <TuiAppProvider value={{ name: "test", version: "test", channel: "test" }}>
          <StorageProvider>
            <ConfigProvider config={createTuiResolvedConfig({ keybinds })}>
              <Keymap.Provider>
                <ClientProvider api={createApi(calls.fetch)}>
                  <DataProvider directory={process.cwd()}>
                    <LocationProvider>
                      <RouteProvider initialRoute={{ type: "session", sessionID: "parent" }}>
                        <ThemeProvider mode={options.mode ?? "dark"} source={{ discover: async () => ({}) }}>
                          <ToastProvider>
                            <DialogProvider>
                              <Content />
                            </DialogProvider>
                          </ToastProvider>
                        </ThemeProvider>
                      </RouteProvider>
                    </LocationProvider>
                  </DataProvider>
                </ClientProvider>
                <AppExit />
              </Keymap.Provider>
            </ConfigProvider>
          </StorageProvider>
        </TuiAppProvider>
      </TestTuiContexts>
    ),
    { width: 100, height: 20, kittyKeyboard: true },
  )
  const data = await ready.promise
  await app.renderOnce()
  return {
    app,
    data,
    setWaitingSession,
    events,
    switched: switched.promise,
    interrupted,
    removed,
    viewed,
    messageReads,
    route: () => route.data,
    dispatch: (command: string) => dispatch(command),
    closed: () => closed,
    listReads: () => listReads,
  }
}

test.each(["light", "dark"] as const)("session waiting status follows own running jobs and session activity in %s mode", async (mode) => {
  setSystemTime(new Date(2_000_000))
  const shell: JobInfo = {
    kind: "shell", id: "job_root_shell", shellID: "sh_root", command: "test", sessionID: "parent",
    status: "running", time: { started: Date.now() - 125_000 },
  }
  const script: JobInfo = {
    kind: "codemode", id: "job_root_script", sessionID: "parent", status: "running", time: { started: Date.now() },
  }
  const child: JobInfo = { ...script, id: "job_child_script", sessionID: "child-c" }
  const busy: JobInfo = { ...script, id: "job_busy_script", sessionID: "child-a" }
  const composer = await renderComposer("subagents", {}, { jobs: [shell, script, child, busy], waiting: true, mode })
  try {
    expect(composer.app.captureCharFrame()).toMatch(/Waiting for 1 shell, 1 script · 2m/)
    composer.app.resize(44, 20)
    await composer.app.renderOnce()
    const narrow = composer.app.captureCharFrame().split("\n")
    const line = narrow.findIndex((row) => row.includes("Waiting for 1 shell, 1 script"))
    expect(line).toBeGreaterThanOrEqual(0)
    expect(narrow[line + 1]).not.toContain("resumes")
    composer.app.resize(100, 20)
    composer.setWaitingSession("child-a")
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).not.toContain("Waiting for")
    composer.setWaitingSession("parent")
    await composer.app.renderOnce()
    composer.app.renderer.start()
    const second: JobInfo = { ...script, id: "job_root_script_2" }
    composer.events.emit({ id: "evt_start", created: 1, type: "experimental.job.updated", data: { info: second } })
    await composer.app.waitForFrame((frame) => frame.includes("2 scripts"))
    const secondShell: JobInfo = { ...shell, id: "job_root_shell_2", shellID: "sh_root_2" }
    composer.events.emit({ id: "evt_shell_start", created: 1, type: "experimental.job.updated", data: { info: secondShell } })
    await composer.app.waitForFrame((frame) => frame.includes("2 shells, 2 scripts"))
    composer.events.emit({ id: "evt_shell_end", created: 1, type: "experimental.job.updated", data: { info: { ...secondShell, status: "completed" } } })
    await composer.app.waitForFrame((frame) => frame.includes("1 shell, 2 scripts"))
    composer.events.emit({ id: "evt_complete", created: 2, type: "experimental.job.updated", data: { info: { ...script, status: "completed" } } })
    await composer.app.waitForFrame((frame) => frame.includes("1 shell, 1 script"))
    composer.events.emit({ id: "evt_cancel", created: 3, type: "experimental.job.updated", data: { info: { ...second, status: "cancelled" } } })
    await composer.app.waitForFrame((frame) => frame.includes("Waiting for 1 shell ·"))
    composer.events.emit({ id: "evt_finish", created: 4, type: "experimental.job.updated", data: { info: { ...shell, status: "completed" } } })
    await composer.app.waitForFrame((frame) => !frame.includes("Waiting for"))
  } finally {
    composer.app.renderer.destroy()
  }
})

test.each(["light", "dark"] as const)("idle subagents show their own running jobs and update in %s mode", async (mode) => {
  const shell: JobInfo = {
    kind: "shell",
    id: "job_shell",
    shellID: "sh_child",
    command: "bun test",
    sessionID: "child-c",
    status: "running",
    time: { started: Date.now() - 65_000 },
  }
  const script: JobInfo = {
    kind: "codemode",
    id: "job_script",
    sessionID: "child-c",
    status: "running",
    time: { started: Date.now() },
  }
  const active: JobInfo = { ...script, id: "job_active", sessionID: "child-a" }
  const composer = await renderComposer("subagents", {}, { jobs: [shell, script, active], mode })
  try {
    const before = composer.app.captureCharFrame()
    expect(before).toContain("First")
    expect(before).toContain("Running")
    expect(before).toContain("Third")
    expect(before).toMatch(/waiting: 1 shell, 1 script.*1m/)
    expect(before.split("\n").find((line) => line.includes("First"))).not.toContain("waiting:")
    composer.app.resize(44, 20)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("waiting: 1 shell, 1 script")

    composer.app.renderer.start()
    composer.events.emit({
      id: "evt_script_done",
      created: 1,
      type: "experimental.job.updated",
      data: { info: { ...script, status: "completed" } },
    })
    await composer.app.waitForFrame((frame) => frame.includes("waiting: 1 shell ·"))
    expect(composer.app.captureCharFrame()).not.toContain("1 script")
    composer.events.emit({
      id: "evt_shell_stopped",
      created: 2,
      type: "experimental.job.updated",
      data: { info: { ...shell, status: "cancelled" } },
    })
    expect(await composer.app.waitForFrame((frame) => !frame.includes("Third"))).not.toContain("waiting:")
  } finally {
    composer.app.renderer.destroy()
  }
})

test.each(["light", "dark"] as const)("subagent rows show model changes in %s mode", async (mode) => {
  const composer = await renderComposer("subagents", {}, { mode })
  try {
    expect(composer.app.captureCharFrame()).toContain("First Claude Sonnet Anthropic · high")
    composer.events.emit({
      id: "evt_model_child_a",
      created: 1,
      type: "session.model.selected",
      durable: { aggregateID: "child-a", seq: 1, version: 1 },
      data: { sessionID: "child-a", model: { id: "opus", providerID: "anthropic", variant: "max" } },
    })
    const deadline = Promise.withResolvers<void>()
    const timeout = setTimeout(() => deadline.reject(new Error("Timed out waiting for model change")), 2000)
    try {
      await Promise.race([composer.switched, deadline.promise])
    } finally {
      clearTimeout(timeout)
    }
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("First Claude Opus Anthropic · max")
    expect(composer.app.captureCharFrame()).toContain("1/2")
    await composer.app.resize(44, 20)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("First")
    expect(composer.app.captureCharFrame()).toContain(" Running")
    expect(composer.app.captureCharFrame()).toContain("1/2")
  } finally {
    composer.app.renderer.destroy()
  }
})

test.each(["light", "dark"] as const)(
  "subagent rows show context percent from loaded usage and omit it when unavailable or limit is unknown in %s mode",
  async (mode) => {
    const composer = await renderComposer("subagents", {}, { mode })
    try {
      const initial = composer.app.captureCharFrame()
      expect(initial).toContain("First Claude Sonnet Anthropic · high")
      expect(initial).not.toContain("% ctx")
      expect(composer.messageReads).toEqual([])

      composer.app.renderer.start()
      composer.events.emit({
        id: "evt_step_start_a",
        created: 1,
        type: "session.step.started",
        durable: { aggregateID: "child-a", seq: 1, version: 1 },
        data: {
          sessionID: "child-a",
          assistantMessageID: "msg_child_a_1",
          agent: "build",
          model: { providerID: "anthropic", id: "sonnet", variant: "high" },
          started: 1,
        },
      })
      composer.events.emit({
        id: "evt_step_end_a",
        created: 2,
        type: "session.step.ended",
        durable: { aggregateID: "child-a", seq: 2, version: 1 },
        data: {
          sessionID: "child-a",
          assistantMessageID: "msg_child_a_1",
          finish: "stop",
          cost: 0.42,
          tokens: { input: 60_000, output: 4_000, reasoning: 2_000, cache: { read: 25_000, write: 5_000 } },
        },
      })
      composer.events.emit({
        id: "evt_step_start_b",
        created: 3,
        type: "session.step.started",
        durable: { aggregateID: "child-b", seq: 1, version: 1 },
        data: {
          sessionID: "child-b",
          assistantMessageID: "msg_child_b_1",
          agent: "build",
          model: { providerID: "anthropic", id: "mystery" },
          started: 3,
        },
      })
      composer.events.emit({
        id: "evt_step_end_b",
        created: 4,
        type: "session.step.ended",
        durable: { aggregateID: "child-b", seq: 2, version: 1 },
        data: {
          sessionID: "child-b",
          assistantMessageID: "msg_child_b_1",
          finish: "stop",
          cost: 0.1,
          tokens: { input: 50_000, output: 1_000, reasoning: 0, cache: { read: 0, write: 0 } },
        },
      })

      const updated = await composer.app.waitForFrame((frame) =>
        frame.includes("First Claude Sonnet Anthropic · high · 48% ctx"),
      )
      const secondRow = updated.split("\n").find((line) => line.includes("Second"))
      expect(secondRow).toBeDefined()
      expect(secondRow).not.toContain("% ctx")

      composer.app.mockInput.pressKey("a", { ctrl: true })
      const inactive = await composer.app.waitForFrame((frame) => frame.includes("Third"))
      expect(inactive.split("\n").find((line) => line.includes("Third"))).not.toContain("% ctx")
      expect(composer.messageReads).toEqual([])

      composer.app.mockInput.pressKey("a", { ctrl: true })
      await composer.app.waitForFrame((frame) => frame.includes("48% ctx"))
      composer.app.resize(44, 20)
      await composer.app.renderOnce()
      const narrow = composer.app.captureCharFrame()
      expect(narrow).toContain("First")
      expect(narrow).toContain(" Running")
    } finally {
      composer.app.renderer.destroy()
    }
  },
)

test("disabled subagent bindings have no component fallbacks", async () => {
  const composer = await renderComposer("subagents", {
    "composer.subagent.up": "none",
    "composer.subagent.down": "none",
    "composer.subagent.select": "none",
    "composer.subagent.interrupt": "none",
  })
  try {
    expect(composer.app.captureCharFrame()).toContain("First")
    composer.app.mockInput.pressArrow("up")
    composer.app.mockInput.pressEnter()
    composer.app.mockInput.pressKey("d", { ctrl: true })
    await composer.app.renderOnce()
    expect(composer.closed()).toBe(0)
    expect(composer.route()).toMatchObject({ type: "session", sessionID: "parent" })
    expect(composer.interrupted).toEqual([])

    composer.app.mockInput.pressArrow("down")
    composer.dispatch("composer.subagent.select")
    expect(composer.route()).toMatchObject({ type: "session", sessionID: "child-a" })
  } finally {
    composer.app.renderer.destroy()
  }
})

test("the inactive subagent filter only changes with its toggle", async () => {
  const composer = await renderComposer("subagents", {})
  try {
    expect(composer.app.captureCharFrame()).toContain("First")
    expect(composer.app.captureCharFrame()).not.toContain("Third")

    composer.app.mockInput.pressKey("a", { ctrl: true })
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("Third")
    expect(composer.app.captureCharFrame()).not.toContain("First")
    expect(composer.app.captureCharFrame()).toContain("1/1")

    composer.app.mockInput.pressEnter()
    expect(composer.route()).toMatchObject({ type: "session", sessionID: "child-c" })
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("Third")
    expect(composer.app.captureCharFrame()).toContain("show active")
    expect(composer.app.captureCharFrame()).not.toContain("First")

    composer.app.mockInput.pressKey("a", { ctrl: true })
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("First")
    expect(composer.app.captureCharFrame()).not.toContain("Third")
  } finally {
    composer.app.renderer.destroy()
  }
})

test("a closed composer does not list subagents", async () => {
  const [open, setOpen] = createSignal(false)
  const composer = await renderComposer("subagents", {}, { open })
  try {
    expect(composer.listReads()).toBe(0)

    setOpen(true)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("First")
    expect(composer.listReads()).toBeGreaterThan(0)

    setOpen(false)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).not.toContain("First")
    setOpen(true)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("First")
  } finally {
    composer.app.renderer.destroy()
  }
})

test("subagent position follows keyboard wrapping, mouse selection and list changes", async () => {
  const composer = await renderComposer("subagents", {})
  try {
    expect(composer.app.captureCharFrame()).toContain("1/2")
    composer.app.mockInput.pressArrow("down")
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("2/2")
    composer.app.mockInput.pressArrow("down")
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("1/2")

    const row = composer.app
      .captureCharFrame()
      .split("\n")
      .findIndex((line) => line.includes("Second"))
    await composer.app.mockMouse.moveTo(5, row)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("2/2")

    composer.app.renderer.start()
    composer.events.emit({
      id: "evt_counter_child_b_done",
      created: 1,
      type: "session.execution.succeeded",
      durable: { aggregateID: "child-b", seq: 1, version: 1 },
      data: { sessionID: "child-b" },
    })
    expect(await composer.app.waitForFrame((frame) => frame.includes("1/1"))).not.toContain("Second")
    composer.events.emit({
      id: "evt_counter_child_a_done",
      created: 2,
      type: "session.execution.succeeded",
      durable: { aggregateID: "child-a", seq: 1, version: 1 },
      data: { sessionID: "child-a" },
    })
    expect(await composer.app.waitForFrame((frame) => frame.includes("0/0"))).toContain("No active subagents")
    composer.app.mockInput.pressKey("a", { ctrl: true })
    expect(await composer.app.waitForFrame((frame) => frame.includes("1/3"))).toContain("Third")

    for (let index = 1; index <= 4; index++) {
      composer.data.session.remember(session(`child-extra-${index}`, `Extra ${index}`, "parent"))
    }
    expect(await composer.app.waitForFrame((frame) => frame.includes("1/7"))).toContain("First")
    for (let index = 0; index < 6; index++) {
      composer.app.mockInput.pressArrow("down")
      await composer.app.renderOnce()
    }
    const last = await composer.app.waitForFrame((frame) => frame.includes("7/7"))
    expect(last).toContain("7/7")
    expect(last).toContain("Extra 4")
    expect(last).not.toContain("Build: First")
    expect(last.split("\n").filter((line) => line.includes("Build:")).length).toBe(5)
    composer.app.mockInput.pressArrow("down")
    const wrapped = await composer.app.waitForFrame((frame) => frame.includes("1/7"))
    expect(wrapped).toContain("1/7")
    expect(wrapped).toContain("Build: First")
    expect(wrapped).not.toContain("Extra 4")
    expect(wrapped.split("\n").filter((line) => line.includes("Build:")).length).toBe(5)
  } finally {
    composer.app.renderer.destroy()
  }
})

test("disabled shell bindings have no component fallbacks", async () => {
  const composer = await renderComposer("shell", {
    "composer.shell.up": "none",
    "composer.shell.down": "none",
    "composer.shell.select": "none",
    "composer.shell.kill": "none",
  })
  try {
    expect(composer.app.captureCharFrame()).toContain("bun test")
    composer.app.mockInput.pressArrow("up")
    composer.app.mockInput.pressEnter()
    composer.app.mockInput.pressKey("d", { ctrl: true })
    await composer.app.renderOnce()
    expect(composer.closed()).toBe(0)
    expect(composer.removed).toEqual([])
    expect(composer.viewed).toEqual([])

    composer.app.mockInput.pressArrow("down")
    composer.dispatch("composer.shell.kill")
    await wait(() => composer.removed.length === 1)
    expect(composer.removed).toEqual(["sh-a"])
  } finally {
    composer.app.renderer.destroy()
  }
})

test("composer tabs switch by mouse and keyboard", async () => {
  const composer = await renderComposer("subagents", {})
  try {
    const lines = composer.app.captureCharFrame().split("\n")
    const row = lines.findIndex((line) => line.includes("Subagents") && line.includes("Shell"))
    await composer.app.mockMouse.click(lines[row].indexOf("Shell"), row)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("bun test")
    expect(composer.app.captureCharFrame()).not.toContain("First")

    await composer.app.mockMouse.click(lines[row].indexOf("Subagents"), row)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("First")
    expect(composer.app.captureCharFrame()).not.toContain("bun test")

    composer.app.mockInput.pressArrow("right")
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("bun test")
  } finally {
    composer.app.renderer.destroy()
  }
})

test("shell list shows one line per command", async () => {
  const composer = await renderComposer("shell", {})
  try {
    const frame = composer.app.captureCharFrame()
    expect(frame).toContain("python3 - <<'PY'")
    expect(frame).not.toContain("import json")
  } finally {
    composer.app.renderer.destroy()
  }
})

test("configured composer bindings work with a focused textarea", async () => {
  const composer = await renderComposer("subagents", { "composer.shell.kill": "ctrl+u" }, { focusedTextarea: true })
  try {
    composer.app.mockInput.pressArrow("right")
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("bun test")
    composer.app.mockInput.pressKey("u", { ctrl: true })
    await wait(() => composer.removed.length === 1)
    expect(composer.removed).toEqual(["sh-a"])
  } finally {
    composer.app.renderer.destroy()
  }
})

test("ctrl+c closes the active composer", async () => {
  const composer = await renderComposer("shell", {})

  try {
    composer.app.mockInput.pressKey("c", { ctrl: true })
    await composer.app.waitFor(() => composer.closed() === 1)
  } finally {
    composer.app.renderer.destroy()
  }
})

test("shell output respects a configured binding with a focused textarea", async () => {
  const composer = await renderComposer("shell", { "composer.shell.select": "ctrl+o" }, { focusedTextarea: true })
  try {
    composer.app.mockInput.pressEnter()
    await composer.app.renderOnce()
    expect(composer.viewed).toEqual([])
    composer.app.mockInput.pressKey("o", { ctrl: true })
    await wait(() => composer.viewed.length > 0)
    await composer.app.renderOnce()
    expect(composer.app.captureCharFrame()).toContain("Shell output")
    expect(composer.viewed).toEqual(["sh-a"])
  } finally {
    composer.app.renderer.destroy()
  }
})

function session(id: string, title: string, parentID?: string) {
  return {
    id,
    projectID: "proj_test",
    title,
    agent: "build",
    location: { directory },
    cost: 0,
    tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
    time: { created: 0, updated: 0 },
    ...(parentID ? { parentID } : {}),
  }
}

function shell(id: string, command: string) {
  return {
    id,
    status: "running" as const,
    command,
    cwd: directory,
    shell: "/bin/sh",
    file: `/tmp/${id}`,
    metadata: { sessionID: "parent" },
    time: { started: 1 },
  }
}

async function wait(fn: () => boolean, timeout = 2000) {
  const start = Date.now()
  while (!fn()) {
    if (Date.now() - start > timeout) throw new Error("timed out waiting for condition")
    await Bun.sleep(10)
  }
}
