import { describe, expect, spyOn } from "bun:test"
import { Context, Deferred, Effect, Fiber, Layer, Schema, Scope, Exit } from "effect"
import { AI, AIError, StreamEvent } from "@opencode/ai/effect"
import { ChatCompletions } from "@opencode/ai/apis"
import { languageModel } from "../../ai/test/lib/model"
import { TestAI, TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Job } from "@opencode/core/job"
import { JobTable } from "@opencode/core/job/sql"
import { CodeModeJob } from "@opencode/core/codemode/job"
import { Tool } from "@opencode/core/tool"
import { ToolOutput } from "@opencode/core/tool-output"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { SubagentAdmission } from "@opencode/core/session/subagent-admission"
import { SubagentAdmissionRun } from "@opencode/core/session/subagent-admission-run"
import { SubagentJob } from "@opencode/core/session/subagent-job"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionEvent } from "@opencode/core/session/event"
import { Bus } from "@opencode/core/bus"
import { SubagentAdmissionStore } from "@opencode/core/session/subagent-admission-store"
import { SubagentCompletion } from "@opencode/core/session/subagent-completion"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInterruptJournal } from "@opencode/core/session/interrupt-journal"
import { KV } from "@opencode/core/kv"
import { Database } from "@opencode/core/database/database"
import { SessionStore } from "@opencode/core/session/store"
import { Provider } from "@opencode/core/provider"
import { Permission } from "@opencode/core/permission"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Shell as ShellSchema } from "@opencode/schema/shell"
import { Session } from "@opencode/core/session"
import { Event } from "@opencode/schema/job"
import { Skill } from "@opencode/schema/skill"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { tempGlobalLayer } from "./fixture/global"
import { offlineModels } from "./fixture/models"
import { admissionFixture, admissionFixtureWithConfig, admissionTests, runningAdmission } from "./fixture/subagent-admission"

const it = admissionTests

const restartOwnership = Effect.fnUntraced(function* (llm: TestLLM.TestInterface) {
  const bus = yield* Bus.Service
  const admissions = yield* SubagentAdmissionStore.Service
  return AppNodeBuilder.build(LayerNode.group([Session.node, Job.node, SessionExecution.node, LocationServiceMap.node]), [
    Database.node.replace(Layer.succeed(Database.Service, yield* Database.Service)),
    Bus.node.replace(Layer.succeed(Bus.Service, bus)),
    SessionProjector.node.replace(Layer.empty),
    KV.node.replace(Layer.succeed(KV.Service, yield* KV.Service)),
    SubagentAdmissionStore.node.replace(Layer.succeed(SubagentAdmissionStore.Service, admissions)),
    Global.node.replace(tempGlobalLayer),
    offlineModels,
    Watcher.node.replace(Watcher.configured({ enabled: false })),
    LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.make(AI.Service, TestAI.make(llm)))),
    SessionRunnerModel.node.replace(Layer.succeed(SessionRunnerModel.Service, {
      select: (session) => Effect.fail(new SessionRunnerModel.ModelNotSelectedError({ sessionID: session.id })),
      resolve: () => Effect.succeed(SessionRunnerModel.resolved(
        languageModel({ id: "review", provider: "test", api: ChatCompletions.with({ baseURL: "https://api.openai.com/v1", metadataKey: "openai" }) }),
        { capabilities: { tools: true, input: ["text"], output: ["text"] }, cost: [], limit: { context: 200_000, output: 32_000 } },
      )),
    })),
  ])
})

describe("subagent admission lifecycle", () => {
  it.live("does not let a replaced host loop block the next plugin follow-up", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm } = yield* admissionFixture
      const subagent = host.experimental.subagent
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const child = yield* sessions.create({ parentID: parent.id, agent: input.agent, model: input.model })
      const descendant = yield* sessions.create({ parentID: child.id, agent: input.agent, model: input.model })
      const blocker = yield* sessions.prompt({ sessionID: descendant.id, text: "Pending descendant", resume: false })
      const locations = yield* LocationServiceMap.Service
      const hookEntered = yield* Deferred.make<void>()
      const leaveHook = yield* Deferred.make<void>()
      yield* PluginHooks.Service.use((hooks) => hooks.register("session", "prompt", (event) =>
        event.sessionID === child.id && event.prompt.text === "First follow-up"
          ? Deferred.succeed(hookEntered, undefined).pipe(Effect.andThen(Deferred.await(leaveHook)))
          : Effect.void,
      )).pipe(Effect.provide(locations.get(parent.location)))

      const gate = yield* llm.gate()
      const returnHostResume = yield* Deferred.make<void>()
      const hostIdle = yield* Deferred.make<void>()
      const resume = sessions.resume
      let hostResume = true
      const resumeSpy = spyOn(sessions, "resume").mockImplementation((sessionID) => {
        if (sessionID !== child.id || !hostResume) return resume(sessionID)
        hostResume = false
        return resume(sessionID).pipe(
          Effect.tap(() => Deferred.succeed(hostIdle, undefined).pipe(Effect.andThen(Deferred.await(returnHostResume)))),
        )
      })
      yield* Effect.addFinalizer(() => Effect.sync(() => resumeSpy.mockRestore()))
      const subagents = yield* SubagentJob.Service
      const jobs = yield* Job.Service
      const old = yield* subagents.start({
        kind: "subagent", childSessionID: child.id, parentSessionID: parent.id, agent: input.agent, description: "Host run",
      })
      yield* gate.started.pipe(Effect.timeout("5 seconds"))
      const oldDone = yield* jobs.wait({ id: child.id, generation: old.generation }).pipe(Effect.forkChild({ startImmediately: true }))
      const prepare = (admissionID: string) => subagent.prepare({ ...input, admissionID, target: { kind: "existing", sessionID: child.id } })
      const start = (admissionID: string, text: string) => subagent.start({
        admissionID, prompt: { text }, delivery: "steer", mode: "background", completion: "parent",
      })
      yield* prepare("first-follow-up")
      yield* prepare("second-follow-up")
      const first = yield* start("first-follow-up", "First follow-up").pipe(Effect.forkChild({ startImmediately: true }))
      yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
      yield* gate.release
      yield* Deferred.await(hostIdle).pipe(Effect.timeout("5 seconds"))
      expect(yield* jobs.pendingHold(child.id, old.generation)).toBeDefined()
      yield* Deferred.succeed(leaveHook, undefined)
      const launched = yield* Fiber.join(first).pipe(Effect.timeout("5 seconds"))
      if (!launched.run) throw new Error("Missing follow-up run")
      yield* sessions.wait(child.id)
      yield* Deferred.succeed(returnHostResume, undefined)
      yield* Fiber.join(oldDone).pipe(Effect.timeout("5 seconds"))

      const second = yield* start("second-follow-up", "Second follow-up").pipe(Effect.timeout("3 seconds"))
      expect(second.run).toEqual(launched.run)
      yield* sessions.cancelInbox({ sessionID: descendant.id, inboxID: blocker.id })
      expect((yield* subagent.wait({ run: launched.run }).pipe(Effect.timeout("5 seconds"))).receipt.status).toBe("completed")
      expect((yield* subagent.get({ admissionID: second.admissionID }))?.status).toBe("completed")
      expect((yield* sessions.context(child.id)).filter((item) => item.type === "user").map((item) => item.text))
        .toEqual(["First follow-up", "Second follow-up"])
    }),
  )

  for (const completion of ["parent", "none"] as const) it.live(
    `admits a plugin follow-up while a finished child holds for a background script (${completion})`, () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm, bus } = yield* admissionFixtureWithConfig({ full_codemode: true })
      const subagent = host.experimental.subagent
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const first = yield* subagent.prepare({ ...input, admissionID: "initial", target: { kind: "create" } })
      const completed = yield* subagent.start({
        admissionID: first.admissionID, prompt: { text: "Initial assignment" }, delivery: "queue", mode: "foreground", completion: "none",
      })
      expect(completed.status).toBe("completed")
      const child = first.childSessionID
      const release = yield* Deferred.make<void>()
      const started = yield* Deferred.make<void>()
      const locations = yield* LocationServiceMap.Service
      const jobs = yield* Job.Service
      yield* Tool.Service.use((tools) => tools.transform((editor) => editor.add({
        name: "wait_for_release",
        description: "Wait for the test to release the script",
        input: Schema.Struct({}),
        execute: () => Deferred.succeed(started, undefined).pipe(
          Effect.andThen(Deferred.await(release)), Effect.as({ content: "background script result" }),
        ),
      }))).pipe(Effect.provide(locations.get(parent.location)))
      yield* llm.push(TestLLM.toolCall("execute-held", "execute", {
        code: "return await tools.wait_for_release({})", background: true,
      }), TestLLM.text("Answer before follow-up", "held"))
      const output = yield* ToolOutput.Service.pipe(Effect.provide(locations.get(parent.location)))
      const earlier = "cm_earlier_background_script"
      yield* CodeModeJob.resume({
        jobs, notices: sessions, output, scope: yield* Effect.scope, sessionID: child, worker: false,
        closed: Effect.succeed(false), started: Effect.void,
        execute: Effect.succeed({ content: [{ type: "text", text: "Earlier background result" }] }),
        background: {
          id: earlier, status: "running", notificationID: CodeModeJob.noticeID(earlier),
          recovery: { kind: "codemode", sessionID: child, jobID: earlier },
        },
      })
      yield* Deferred.await(started).pipe(Effect.timeout("5 seconds"))
      yield* sessions.wait(child)
      const pending = yield* jobs.pendingBackground
      const held = pending.find((job) => job.id === child)
      const script = pending.find((job) => job.recovery.kind === "codemode" && job.recovery.sessionID === child)
      if (!held || !script) throw new Error("Expected a host-held child job and its running script")
      expect(held).toMatchObject({ status: "running", recovery: { kind: "subagent" } })
      expect(held.recovery).not.toHaveProperty("pluginID")
      expect(script.status).toBe("running")
      expect((yield* sessions.get(child)).outcome).toBe("succeeded")

      const second = yield* subagent.prepare({ ...input, admissionID: "after-held", target: { kind: "existing", sessionID: child } })
      const start = {
        admissionID: second.admissionID, prompt: { text: "Plugin follow-up" }, delivery: "steer", mode: "background", completion,
      } as const
      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      yield* sessions.prompt({ sessionID: child, text: "An independent wake" })
      yield* gate.started.pipe(Effect.timeout("5 seconds"))
      expect(yield* subagent.start(start).pipe(Effect.flip)).toMatchObject({ reason: "Active generation owner or completion differs" })
      yield* gate.release
      yield* sessions.wait(child)

      const notices: { id: SessionMessage.ID; text: string }[] = []
      const reported = yield* Deferred.make<void>()
      const unsubscribe = yield* bus.listen((event) => {
        if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
        const data = Schema.decodeUnknownSync(Schema.toType(SessionEvent.InboxEnqueued.data))(event.data)
        if (data.item.type !== "synthetic" || data.item.payload.metadata?.childID !== child) return Effect.void
        notices.push({ id: data.inboxID, text: data.item.payload.text })
        return notices.length === (completion === "parent" ? 2 : 1)
          ? Deferred.succeed(reported, undefined).pipe(Effect.asVoid) : Effect.void
      })
      yield* Effect.addFinalizer(() => unsubscribe)
      const followUp = yield* subagent.start(start)
      if (!followUp.run) throw new Error("Missing follow-up run")
      expect(followUp.status).toBe("running")
      yield* sessions.wait(child)
      expect(yield* sessions.context(child)).toContainEqual(expect.objectContaining({ type: "user", text: "Plugin follow-up" }))
      expect(yield* jobs.get(script.id)).toMatchObject({ status: "running" })

      const notificationID = SessionMessage.ID.make(`msg_subagent_${followUp.run.generation}`)
      const acknowledged = yield* jobs.acknowledged(child)
      if (!acknowledged) throw new Error("Missing follow-up acknowledgement")
      yield* Deferred.succeed(release, undefined)
      yield* Deferred.await(reported).pipe(Effect.timeout("5 seconds"))
      yield* Deferred.await(acknowledged).pipe(Effect.timeout("5 seconds"))
      expect((yield* subagent.wait({ run: followUp.run })).receipt).toMatchObject({
        status: "completed", output: expect.stringContaining("Review complete"),
      })
      yield* sessions.wait(child)
      expect(yield* sessions.context(child)).toContainEqual(expect.objectContaining({
        type: "synthetic", id: script.notificationID, text: expect.stringContaining("background script result"),
      }))
      expect(notices).toEqual([
        { id: held.notificationID, text: expect.stringContaining("Answer before follow-up") },
        ...(completion === "parent" ? [{ id: notificationID, text: expect.stringContaining('state="completed"') }] : []),
      ])
      if (completion === "parent") expect(notices[1]?.text).not.toContain("Answer before follow-up")
    }),
  )

  it.live("rejects starts with a different plugin owner or completion on a running generation", () =>
    Effect.gen(function* () {
      const { input, parent, run, gate } = yield* runningAdmission
      yield* Effect.addFinalizer(() => gate.release)
      const locations = yield* LocationServiceMap.Service
      yield* Effect.gen(function* () {
        const admission = yield* SubagentAdmission.Service
        const runs = yield* SubagentAdmissionRun.Service
        for (const [pluginID, completion] of [["other-plugin", "parent"], ["lifetime-owner", "none"]] as const) {
          const prepared = yield* admission.prepare(pluginID, {
            ...input, admissionID: "conflicting-follow-up", target: { kind: "existing", sessionID: run.childSessionID },
          })
          expect(yield* runs.start(pluginID, {
            admissionID: prepared.admissionID, prompt: { text: "Do not admit" }, delivery: "steer", mode: "background", completion,
          }).pipe(Effect.flip)).toMatchObject({ reason: "Active generation owner or completion differs" })
        }
      }).pipe(Effect.provide(locations.get(parent.location)))
    }),
  )

  it.live("cancels unread handoff input when the replacement job is cancelled before registration", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent } = yield* admissionFixture
      const subagent = host.experimental.subagent
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const child = yield* sessions.create({ parentID: parent.id, agent: input.agent, model: input.model })
      const descendant = yield* sessions.create({ parentID: child.id, agent: input.agent, model: input.model })
      yield* sessions.prompt({ sessionID: descendant.id, text: "Pending descendant", resume: false })
      yield* sessions.prompt({ sessionID: child.id, text: "Create a held report" })
      yield* sessions.wait(child.id)
      const prepared = yield* subagent.prepare({ ...input, admissionID: "cancel-handoff", target: { kind: "existing", sessionID: child.id } })
      const jobs = yield* Job.Service
      const scope = yield* Effect.scope
      const marked = yield* Deferred.make<void>()
      const startJob = jobs.start
      const spy = spyOn(jobs, "start").mockImplementation((request) => {
        if (request.id !== child.id || request.recovery?.kind !== "subagent" || !request.recovery.pluginID)
          return startJob(request)
        return startJob({ ...request, cancel: Deferred.succeed(marked, undefined).pipe(
          Effect.andThen(request.cancel ?? Effect.void),
        ) }).pipe(Effect.tap((job) =>
          jobs.cancel(job.id, job.generation).pipe(
            Effect.forkIn(scope, { startImmediately: true }), Effect.andThen(Deferred.await(marked)),
          ),
        ))
      })
      yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()))
      const started = yield* subagent.start({
        admissionID: prepared.admissionID, prompt: { text: "Must not reach the child" },
        delivery: "steer", mode: "background", completion: "parent",
      }).pipe(Effect.timeout("5 seconds"))
      if (!started.run) throw new Error("Missing cancelled run reference")
      expect((yield* subagent.wait({ run: started.run }).pipe(Effect.timeout("5 seconds"))).receipt)
        .toMatchObject({ status: "cancelled", error: expect.stringContaining("Must not reach the child") })
      expect((yield* sessions.inbox(child.id)).filter((item) => item.type === "user")).toEqual([])
      expect((yield* sessions.context(child.id)).filter((item) => item.type === "user").map((item) => item.text))
        .toEqual(["Create a held report"])
    }),
  )

  it.live("recovers an accepted follow-up over an idle host job whose loop has already ended", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm } = yield* admissionFixture
      const subagent = host.experimental.subagent
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const child = yield* sessions.create({ parentID: parent.id, agent: input.agent, model: input.model })
      const descendant = yield* sessions.create({ parentID: child.id, agent: input.agent, model: input.model })
      const blocker = yield* sessions.prompt({ sessionID: descendant.id, text: "Pending descendant", resume: false })
      const prepared = yield* subagent.prepare({ ...input, admissionID: "recover-handoff", target: { kind: "existing", sessionID: child.id } })
      const admissions = yield* SubagentAdmissionStore.Service
      const entry = yield* admissions.get("lifetime-owner", prepared.admissionID)
      if (!entry || !prepared.promptID) throw new Error("Missing prepared admission")
      const run = { childSessionID: child.id, generation: "interrupted-handoff" }
      // The accepted checkpoint survived, but the replacement job row did not exist yet.
      yield* admissions.put({ ...entry, generation: run.generation, status: "accepted", start: {
        promptID: prepared.promptID, prompt: { text: "Recover the accepted prompt" }, delivery: "queue", mode: "background", completion: "none",
      } })
      const gate = yield* llm.gate()
      const observed = yield* Deferred.make<void>()
      const messages = sessions.messages
      const spy = spyOn(sessions, "messages").mockImplementation((request) => messages(request).pipe(
        Effect.tap(() => request.sessionID === child.id && request.limit === 20 ? Deferred.succeed(observed, undefined) : Effect.void),
      ))
      yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()))
      const subagents = yield* SubagentJob.Service
      const native = yield* subagents.start({
        kind: "subagent", childSessionID: child.id, parentSessionID: parent.id, agent: input.agent, description: "Host after restart",
      })
      yield* gate.started.pipe(Effect.timeout("5 seconds"))
      yield* gate.release
      yield* sessions.wait(child.id)
      yield* Deferred.await(observed).pipe(Effect.timeout("5 seconds"))
      // The host loop observes messages while it holds this serializer, before it marks its generation ending.
      yield* admissions.serialized(Effect.void)
      const jobs = yield* Job.Service
      expect(yield* jobs.pendingHold(child.id, native.generation)).toBeDefined()
      expect(yield* subagent.ready({ run }).pipe(Effect.timeout("5 seconds"))).toMatchObject({ status: "running", run })
      yield* sessions.wait(child.id)
      expect(yield* sessions.context(child.id)).toContainEqual(expect.objectContaining({ text: "Recover the accepted prompt" }))
      yield* sessions.cancelInbox({ sessionID: descendant.id, inboxID: blocker.id })
      expect((yield* subagent.wait({ run }).pipe(Effect.timeout("5 seconds"))).receipt.status).toBe("completed")
    }),
  )

  for (const status of ["completed", "error"] as const) it.live(`finds a terminal generation (${status}) in the outbox and admits its report once`, () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, bus } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "owed", target: { kind: "create" } })
      const store = yield* SubagentAdmissionStore.Service
      const entry = yield* store.get("lifetime-owner", prepared.admissionID)
      if (!entry) throw new Error("Missing prepared admission")
      const run = { childSessionID: entry.childSessionID, generation: "retained-report" }
      const notificationID = SessionMessage.ID.make("msg_subagent_retained-report")
      const outcome = status === "error" ? { error: "Wake failed" } : { output: "result" }
      yield* store.put({ ...entry, status, ...outcome, generation: run.generation,
        ...(status === "error" ? { unreportedAnswers: "Answer before restart" } : {}),
      })
      const db = (yield* Database.Service).db
      // This is the durable state after settlement and before report admission.
      yield* db.insert(JobTable).values({
        id: run.childSessionID, notification_id: notificationID, session_id: parent.id, child_session_id: run.childSessionID,
        kind: "subagent", status, ...outcome,
        recovery: { ...run, kind: "subagent", pluginID: "lifetime-owner", admissionID: entry.admissionID,
          parentSessionID: parent.id, agent: entry.agent, description: "owed report", completion: "parent" },
      }).run()
      const notices: string[] = []
      yield* bus.listen((event) => {
        if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
        const data = Schema.decodeUnknownSync(Schema.toType(SessionEvent.InboxEnqueued.data))(event.data)
        if (data.inboxID === notificationID && data.item.type === "synthetic") notices.push(data.item.payload.text)
        return Effect.void
      })
      const locations = yield* LocationServiceMap.Service
      const reportWork = (pluginID: string, owns: boolean) => SubagentAdmissionRun.Service.use((service) =>
        service.recoveryWork(pluginID, () => owns),
      ).pipe(Effect.provide(locations.get(parent.location)))
      expect((yield* reportWork("lifetime-owner", true)).reports).toEqual([run])
      expect((yield* reportWork("other-plugin", true)).reports).toEqual([])
      expect((yield* reportWork("lifetime-owner", false)).reports).toEqual([])

      yield* Effect.all([host.experimental.subagent.ready({ run }), host.experimental.subagent.ready({ run })], { concurrency: 2 })
      expect((yield* reportWork("lifetime-owner", true)).reports).toEqual([])
      expect(notices).toEqual([expect.stringContaining(status === "error"
        ? "Wake failed\n\nUnreported answers:\nAnswer before restart"
        : "\nresult\n")])
      expect(yield* host.experimental.subagent.get({ run })).toMatchObject({ status, ...outcome })
    }),
  )
  // The durable state a restart leaves before the plugin recovers a generation: a row and an admission without a Job.
  const interruptedGeneration = Effect.fnUntraced(function* (
    fixture: Effect.Success<typeof admissionFixture>,
    admissionID: string,
    status: "running" | "cancelled",
  ) {
    const { host, input, parent } = fixture
    const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID, target: { kind: "create" } })
    const store = yield* SubagentAdmissionStore.Service
    const entry = yield* store.get("lifetime-owner", admissionID)
    if (!entry) throw new Error("Missing prepared admission")
    yield* store.put({ ...entry, status, generation: admissionID })
    const db = (yield* Database.Service).db
    yield* db.insert(JobTable).values({
      id: prepared.childSessionID, notification_id: SessionMessage.ID.make(`msg_subagent_${admissionID}`),
      session_id: parent.id, child_session_id: prepared.childSessionID, kind: "subagent", status: "running",
      recovery: { kind: "subagent", pluginID: "lifetime-owner", admissionID, generation: admissionID,
        childSessionID: prepared.childSessionID, parentSessionID: parent.id, agent: entry.agent,
        description: "interrupted", completion: "parent" },
    }).run()
    return prepared.childSessionID
  })

  it.live("settles the row of a generation cancelled before its recovery started a Job", () =>
    Effect.gen(function* () {
      const fixture = yield* admissionFixture
      const { sessions, host, parent, bus } = fixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const childSessionID = yield* interruptedGeneration(fixture, "denied", "running")
      const jobs = yield* Job.Service
      const updates: unknown[] = []
      yield* bus.listen((event) => Effect.sync(() => {
        if (event.type === Event.Updated.type) updates.push(event.data)
      }))

      yield* host.experimental.subagent.cancel({ admissionID: "denied" })

      expect(yield* jobs.backgroundJobs).toEqual([])
      expect(updates).toMatchObject([{ info: { kind: "subagent", id: childSessionID, status: "cancelled" } }])
      expect(yield* sessions.inbox(parent.id)).toEqual([])
    }),
  )

  it.live("settles orphan rows at restart without reviving their child and keeps recoverable ones", () =>
    Effect.gen(function* () {
      const fixture = yield* admissionFixture
      const { sessions, parent, llm } = fixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const orphan = yield* interruptedGeneration(fixture, "orphan", "cancelled")
      const recoverable = yield* interruptedGeneration(fixture, "recoverable", "running")
      const store = yield* SessionStore.Service
      yield* store.claim(orphan)
      const jobs = yield* Job.Service
      const restart = yield* SessionRestart.Service

      yield* restart.resumeSuspendedSessions

      expect((yield* jobs.backgroundJobs).map((job) => job.id)).toEqual([recoverable])
      expect(yield* store.listSuspended()).toEqual([])
      expect(yield* sessions.messages({ sessionID: orphan })).toEqual([])
      expect(yield* sessions.inbox(parent.id)).toEqual([])
      expect(yield* llm.requests()).toEqual([])
    }),
  )

  it.live("reports earlier answers once when a held background plugin wake fails", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, bus, llm } = yield* admissionFixture
      const jobs = yield* Job.Service
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "held-failure", target: { kind: "create" } })
      const child = prepared.childSessionID
      const descendant = yield* sessions.create({ parentID: child, agent: input.agent, model: input.model })
      const blocker = yield* sessions.prompt({ sessionID: descendant.id, text: "Hold child", resume: false })
      yield* llm.push(TestLLM.text("Answer before failure", "held"))
      const started = yield* host.experimental.subagent.start({
        admissionID: prepared.admissionID, prompt: { text: "Inspect" }, delivery: "queue", mode: "background", completion: "parent",
      })
      if (!started.run) throw new Error("Native start omitted its run reference")
      const run = started.run
      yield* sessions.wait(child)
      expect(yield* jobs.subagentAfterSeq(child)).toBeNumber()
      const notices: string[] = []
      yield* bus.listen((event) => {
        if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
        const data = Schema.decodeUnknownSync(Schema.toType(SessionEvent.InboxEnqueued.data))(event.data)
        if (data.item.type === "synthetic" && data.item.payload.metadata?.childID === child) notices.push(data.item.payload.text)
        return Effect.void
      })
      const acknowledged = yield* jobs.acknowledged(child)
      if (!acknowledged) throw new Error("Held Job omitted its acknowledgement")
      yield* llm.push(TestLLM.failAfter(new AIError({ reason: new AIError.InvalidRequest({ message: "Wake failed" }) })))
      yield* sessions.prompt({ sessionID: child, text: "Wake" })
      const result = yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("5 seconds"))
      yield* Deferred.await(acknowledged).pipe(Effect.timeout("5 seconds"))
      expect(result.receipt).toMatchObject({ status: "error", error: "Wake failed" })
      expect((yield* jobs.get(child))?.error).toBe("Wake failed")
      expect(notices).toEqual([expect.stringContaining("Wake failed\n\nUnreported answers:\nAnswer before failure")])
      expect(yield* jobs.subagentAfterSeq(child)).toBeUndefined()

      yield* sessions.cancelInbox({ sessionID: descendant.id, inboxID: blocker.id })
      yield* sessions.wait(parent.id)
      const successor = yield* host.experimental.subagent.prepare({ ...input, admissionID: "held-successor", target: { kind: "existing", sessionID: child } })
      yield* llm.push(TestLLM.text("Successor answer", "successor"))
      const next = yield* host.experimental.subagent.start({
        admissionID: successor.admissionID, prompt: { text: "Continue" }, delivery: "queue", mode: "background", completion: "parent",
      })
      if (!next.run) throw new Error("Successor omitted its run reference")
      expect(next.run.generation).not.toBe(run.generation)
      const nextAck = yield* jobs.acknowledged(child)
      if (!nextAck) throw new Error("Successor omitted its acknowledgement")
      expect((yield* host.experimental.subagent.wait({ run: next.run }).pipe(Effect.timeout("5 seconds"))).receipt)
        .toMatchObject({ status: "completed", output: "Successor answer" })
      yield* Deferred.await(nextAck).pipe(Effect.timeout("5 seconds"))
      expect(notices).toHaveLength(2)
      expect(notices[1]).toContain("\nSuccessor answer\n")
      expect(notices[1]).not.toContain("Answer before failure")
    }),
  )

  for (const boundary of ["drain", "recheck"] as const) {
    const completion = boundary === "drain" ? "parent" : "none"
    it.live(`releases a plugin generation after a descendant inbox blocker clears through ${boundary} (completion: ${completion})`, () =>
      Effect.gen(function* () {
        const { sessions, host, input, parent, bus, llm } = yield* admissionFixtureWithConfig({})
        const jobs = yield* Job.Service
        const inbox = yield* SessionInbox.Service
        yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
        const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "join-blocker", target: { kind: "create" } })
        yield* llm.push(TestLLM.text("Earlier response outside the generation", "earlier"))
        yield* sessions.prompt({ sessionID: prepared.childSessionID, text: "Earlier work" })
        yield* sessions.wait(prepared.childSessionID)
        yield* sessions.wait(parent.id)
        const descendant = yield* sessions.create({ parentID: prepared.childSessionID, agent: input.agent, model: input.model })
        const blocker = SessionMessage.ID.create()
        yield* sessions.prompt({ sessionID: descendant.id, id: blocker, text: "Pending descendant work", delivery: "queue", resume: false })
        const notices: SessionMessage.ID[] = []
        const unsubscribe = yield* bus.listen((event) => {
          if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
          const data = Schema.decodeUnknownSync(Schema.toType(SessionEvent.InboxEnqueued.data))(event.data)
          return Effect.sync(() => {
            if (data.item.type === "synthetic" && data.item.payload.metadata?.childID === prepared.childSessionID)
              notices.push(data.inboxID)
          })
        })
        yield* Effect.addFinalizer(() => unsubscribe)
        yield* llm.push(TestLLM.text("Initial response", "initial"))
        const started = yield* host.experimental.subagent.start({
          admissionID: prepared.admissionID, prompt: { text: "Inspect" }, delivery: "queue", mode: "background", completion,
        })
        if (!started.run) throw new Error("Native start omitted its run reference")
        const run = started.run
        yield* sessions.wait(run.childSessionID)
        expect((yield* sessions.get(run.childSessionID)).outcome).toBe("succeeded")
        expect((yield* jobs.pendingBackground).find((job) => job.id === run.childSessionID)).toMatchObject({
          status: "running", recovery: { afterSeq: expect.any(Number) },
        })
        expect(notices).toEqual([])
        const acknowledged = yield* jobs.acknowledged(run.childSessionID)
        if (!acknowledged) throw new Error("Held Job omitted its acknowledgement")

        if (boundary === "drain") {
          const gate = yield* llm.gate()
          yield* llm.push(TestLLM.text("Final response", "final"))
          yield* sessions.prompt({ sessionID: run.childSessionID, text: "Finish" })
          yield* gate.started.pipe(Effect.timeout("5 seconds"))
          yield* inbox.cancel({ id: blocker, sessionID: descendant.id })
          yield* gate.release
          yield* sessions.wait(run.childSessionID)
        } else {
          yield* sessions.cancelInbox({ sessionID: descendant.id, inboxID: blocker })
        }

        const result = yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("5 seconds"))
        yield* Deferred.await(acknowledged).pipe(Effect.timeout("5 seconds"))
        expect(notices).toEqual(completion === "parent" ? [SessionMessage.ID.make(`msg_subagent_${run.generation}`)] : [])
        expect(result.receipt).toMatchObject({
          status: "completed", output: boundary === "drain" ? "Initial response\n\nFinal response" : "Initial response",
        })
      }),
    )
  }

  it.live("output-model gate leaves host-generated no-text output unattributed", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      yield* llm.push(TestLLM.stop(StreamEvent.toolCall({ id: "hosted-1", name: "web_search", input: {}, providerExecuted: true })))
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "output-model-no-text", target: { kind: "create" } })
      const receipt = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "inspect" }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
      expect(receipt.status).toBe("completed")
      expect(receipt.output).toBe(SubagentCompletion.NO_TEXT)
      expect(receipt.outputModel).toBeUndefined()
    }),
  )

  it.live("output-model gate attributes actual text even when it equals the no-text fallback", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      yield* llm.push(TestLLM.text(SubagentCompletion.NO_TEXT, "fallback-text"))
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "output-model-fallback-text", target: { kind: "create" } })
      const receipt = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "inspect" }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
      expect(receipt.status).toBe("completed")
      expect(receipt.output).toBe(SubagentCompletion.NO_TEXT)
      expect(receipt.outputModel).toEqual(input.model)
    }),
  )

  it.live("output-model gate keeps a successful result when the optional observation defects", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const store = yield* SessionStore.Service
      const observer = spyOn(store, "lastAssistantAfter").mockImplementation(() => Effect.die(new Error("Synthetic observation failure")))
      yield* Effect.addFinalizer(() => Effect.sync(() => observer.mockRestore()))
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "output-model-observation-defect", target: { kind: "create" } })
      const receipt = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "inspect" }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
      expect(receipt.status).toBe("completed")
      expect(receipt.output).toBe("Review complete")
      expect(receipt.outputModel).toBeUndefined()
    }),
  )

  it.live("output-model gate propagates interruption of the optional observation", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const store = yield* SessionStore.Service
      const observer = spyOn(store, "lastAssistantAfter").mockImplementation(() => Effect.interrupt)
      yield* Effect.addFinalizer(() => Effect.sync(() => observer.mockRestore()))
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "output-model-observation-interrupted", target: { kind: "create" } })
      const receipt = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "inspect" }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
      expect(receipt.status).toBe("cancelled")
      expect(receipt.outputModel).toBeUndefined()
    }),
  )

  for (const observed of [true, false]) {
    it.live(`reports the output-producing model only when generation evidence is ${observed ? "available" : "missing"}`, () =>
      Effect.gen(function* () {
        const { sessions, host, input, parent } = yield* admissionFixture
        yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
        const selected = Model.Ref.make({ providerID: input.model.providerID, id: Model.ID.make("selected") })
        const locations = yield* LocationServiceMap.Service
        yield* Effect.gen(function* () {
          const providers = yield* Provider.Service
          yield* providers.transform((editor) => editor.models.update(selected.providerID, selected.id, () => {}))
        }).pipe(Effect.provide(locations.get(parent.location)))
        if (!observed) {
          const store = yield* SessionStore.Service
          const observer = spyOn(store, "lastAssistantAfter").mockImplementation(() => Effect.succeed(undefined))
          yield* Effect.addFinalizer(() => Effect.sync(() => observer.mockRestore()))
        }
        const prepared = yield* host.experimental.subagent.prepare({ ...input, model: selected, admissionID: `output-model-${observed}`, target: { kind: "create" } })
        const receipt = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "inspect" }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
        expect(receipt.status).toBe("completed")
        expect(receipt.outputModel).toEqual(observed ? input.model : undefined)
      }),
    )
  }

  it.live("restarts a running admission after a model change with its original generation and initial model", () =>
    Effect.gen(function* () {
      // given
      const { sessions, host, input, parent, llm, bus } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "restart-model-change", target: { kind: "create" } })
      const locations = yield* LocationServiceMap.Service
      yield* Effect.gen(function* () {
        const admissions = yield* SubagentAdmissionStore.Service
        const ownership = yield* restartOwnership(llm)
        const originalScope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(originalScope, Exit.void))
        const original = yield* Layer.buildWithScope(Layer.fresh(ownership), originalScope)
        const originalLocations = Context.get(original, LocationServiceMap.Service)
        const originalRuns = yield* SubagentAdmissionRun.Service.pipe(Effect.provide(originalLocations.get(parent.location)))
        const model = Model.Ref.make({ providerID: input.model.providerID, id: Model.ID.make("fallback"), variant: Model.VariantID.make("high") })
        const start = { admissionID: prepared.admissionID, prompt: { text: "restart after model change" }, delivery: "queue" as const, mode: "background" as const, completion: "parent" as const }
        yield* sessions.switchModel({ sessionID: prepared.childSessionID, model })
        expect(yield* originalRuns.start("lifetime-owner", start).pipe(Effect.flip)).toMatchObject({ reason: "Prepared child binding changed" })
        yield* sessions.switchModel({ sessionID: prepared.childSessionID, model: input.model })
        const primary = yield* llm.gate()
        yield* Effect.addFinalizer(() => primary.release)
        const started = yield* originalRuns.start("lifetime-owner", start)
        if (started.run === undefined) throw new Error("Native start omitted its run reference")
        const run = started.run
        yield* primary.started.pipe(Effect.timeout("2 seconds"))

        // when
        yield* Scope.close(originalScope, Exit.void)
        yield* sessions.switchModel({ sessionID: prepared.childSessionID, model })
        const restartedScope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(restartedScope, Exit.void))
        const restarted = yield* Layer.buildWithScope(Layer.fresh(ownership), restartedScope)
        const jobs = Context.get(restarted, Job.Service)
        const restartedLocations = Context.get(restarted, LocationServiceMap.Service)
        const runs = yield* SubagentAdmissionRun.Service.pipe(Effect.provide(restartedLocations.get(parent.location)))
        expect(yield* jobs.get(run.childSessionID)).toBeUndefined()
        expect((yield* jobs.pendingBackground).map((job) => [job.status, job.recovery])).toEqual([["running", expect.objectContaining({ pluginID: "lifetime-owner", generation: run.generation, parentSessionID: parent.id, childSessionID: run.childSessionID, agent: input.agent })]])
        const completion = yield* Deferred.make<void>()
        yield* bus.listen((event) => event.type === SessionEvent.InboxEnqueued.type && event.durable?.aggregateID === parent.id
          ? Deferred.succeed(completion, undefined).pipe(Effect.asVoid) : Effect.void)
        const resumed = yield* llm.gate()
        yield* Effect.addFinalizer(() => resumed.release)
        const ready = yield* runs.ready("lifetime-owner", { run }).pipe(Effect.timeout("2 seconds"))

        // then
        expect(ready).toMatchObject({ status: "running", run })
        expect((yield* jobs.get(run.childSessionID))?.generation).toBe(run.generation)
        expect((yield* sessions.get(run.childSessionID)).model).toEqual(model)
        expect((yield* admissions.get("lifetime-owner", prepared.admissionID))?.model).toEqual(input.model)
        yield* resumed.started.pipe(Effect.timeout("2 seconds"))
        yield* resumed.release
        expect((yield* runs.wait("lifetime-owner", { run }).pipe(Effect.timeout("2 seconds"))).receipt).toMatchObject({ status: "completed", run, output: "Review complete" })
        yield* Deferred.await(completion).pipe(Effect.timeout("2 seconds"))
        yield* runs.ready("lifetime-owner", { run })
        expect((yield* sessions.inbox(parent.id)).filter((item) => item.type === "synthetic")).toHaveLength(1)
      }).pipe(Effect.provide(locations.get(parent.location)))
    }),
  )

  for (const completion of ["parent", "none"] as const) {
    it.live(`restores a held plugin generation without replaying its joined replies (completion: ${completion})`, () =>
      Effect.gen(function* () {
        const { sessions, host, input, parent, bus, llm } = yield* admissionFixtureWithConfig({})
        yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
        const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "restart-held", target: { kind: "create" } })
        const descendant = yield* sessions.create({ parentID: prepared.childSessionID, agent: input.agent, model: input.model })
        const blocker = SessionMessage.ID.create()
        yield* sessions.prompt({ sessionID: descendant.id, id: blocker, text: "Pending descendant work", delivery: "queue", resume: false })

        const ownership = yield* restartOwnership(llm)
        const originalScope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(originalScope, Exit.void))
        const original = yield* Layer.buildWithScope(Layer.fresh(ownership), originalScope)
        const originalSessions = Context.get(original, Session.Service)
        const originalJobs = Context.get(original, Job.Service)
        const originalLocations = Context.get(original, LocationServiceMap.Service)
        const originalRuns = yield* SubagentAdmissionRun.Service.pipe(Effect.provide(originalLocations.get(parent.location)))
        yield* llm.push(TestLLM.text("Initial response", "initial"), TestLLM.text("Final response", "final"))
        const started = yield* originalRuns.start("lifetime-owner", {
          admissionID: prepared.admissionID, prompt: { text: "Inspect" }, delivery: "queue", mode: "background", completion,
        })
        if (!started.run) throw new Error("Native start omitted its run reference")
        const run = started.run
        yield* originalSessions.wait(run.childSessionID)
        yield* originalSessions.prompt({ sessionID: run.childSessionID, text: "Finish" })
        yield* originalSessions.wait(run.childSessionID)
        const cursor = yield* originalJobs.subagentAfterSeq(run.childSessionID)
        expect(cursor).toBeNumber()
        yield* Scope.close(originalScope, Exit.void)

        const restarted = yield* Layer.build(Layer.fresh(ownership))
        const restartedSessions = Context.get(restarted, Session.Service)
        const restartedJobs = Context.get(restarted, Job.Service)
        const restartedLocations = Context.get(restarted, LocationServiceMap.Service)
        const restartedRuns = yield* SubagentAdmissionRun.Service.pipe(Effect.provide(restartedLocations.get(parent.location)))
        let childStarts = 0
        const notices: { id: SessionMessage.ID; text: string }[] = []
        const unsubscribe = yield* bus.listen((event) => {
          if (event.type === SessionEvent.Execution.Started.type && event.durable?.aggregateID === run.childSessionID)
            return Effect.sync(() => { childStarts++ })
          if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
          const data = Schema.decodeUnknownSync(Schema.toType(SessionEvent.InboxEnqueued.data))(event.data)
          if (data.item.type !== "synthetic" || data.item.payload.metadata?.childID !== run.childSessionID) return Effect.void
          const text = data.item.payload.text
          return Effect.sync(() => { notices.push({ id: data.inboxID, text }) })
        })
        yield* Effect.addFinalizer(() => unsubscribe)
        expect(yield* restartedRuns.ready("lifetime-owner", { run })).toMatchObject({ status: "running", run })
        expect((yield* restartedJobs.pendingBackground).find((job) => job.id === run.childSessionID)).toMatchObject({
          status: "running", recovery: { generation: run.generation, afterSeq: cursor },
        })
        expect(notices).toEqual([])
        const acknowledged = yield* restartedJobs.acknowledged(run.childSessionID)
        if (!acknowledged) throw new Error("Held Job omitted its acknowledgement")
        yield* restartedSessions.cancelInbox({ sessionID: descendant.id, inboxID: blocker })
        const result = yield* restartedRuns.wait("lifetime-owner", { run }).pipe(Effect.timeout("5 seconds"))
        yield* Deferred.await(acknowledged).pipe(Effect.timeout("5 seconds"))
        yield* restartedRuns.ready("lifetime-owner", { run })

        const output = "Initial response\n\nFinal response"
        expect(result.receipt).toMatchObject({ status: "completed", run, output,
          outputModel: { id: input.model.id, providerID: input.model.providerID },
        })
        expect(notices).toEqual(completion === "parent" ? [{
          id: SessionMessage.ID.make(`msg_subagent_${run.generation}`), text: expect.stringContaining(output),
        }] : [])
        expect(childStarts).toBe(0)
      }),
    )
  }

  it.live("preserves a delegated generation through a plugin timeout and delivers its recovered result once", () =>
    Effect.gen(function* () {
      // given
      const { sessions, host, input, bus, parent, llm } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const completion = yield* Deferred.make<void>()
      yield* bus.listen((event) => event.type === SessionEvent.InboxEnqueued.type && event.durable?.aggregateID === parent.id
        ? Deferred.succeed(completion, undefined).pipe(Effect.asVoid) : Effect.void)
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "recover-timeout", target: { kind: "create" } })
      const primary = yield* llm.gate()
      yield* Effect.addFinalizer(() => primary.release)
      const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "recover timeout" }, delivery: "queue", mode: "background", completion: "parent" })
      if (started.run === undefined) throw new Error("Native start omitted its run reference")
      const run = started.run
      yield* primary.started.pipe(Effect.timeout("2 seconds"))

      // when
      const fallback = yield* llm.gate()
      yield* Effect.addFinalizer(() => fallback.release)
      const owner = { pluginID: "lifetime-owner", lifetime: "timeout-test" }
      expect(yield* sessions.recover({ sessionID: prepared.childSessionID, owner }, (boundaryID) => Effect.gen(function* () {
        expect((yield* host.experimental.subagent.get({ run }))?.status).toBe("running")
        expect(yield* sessions.recover({ sessionID: prepared.childSessionID, owner }, () => Effect.die("Duplicate recovery callback ran"))).toBe(false)
        const recovery = { sessionID: prepared.childSessionID, boundaryID, id: SessionMessage.ID.create(), text: "Continue the existing task after the model timeout.", recovery: owner }
        expect(yield* sessions.continueAfterFailure(recovery)).toBe("admitted")
        expect(yield* sessions.continueAfterFailure(recovery)).toBe("duplicate")
        yield* sessions.closeRecovery(owner)
        return true
      }))).toBe(true)
      yield* fallback.started.pipe(Effect.timeout("2 seconds"))
      yield* fallback.release

      // then
      const final = yield* host.experimental.subagent.wait({ run: started.run }).pipe(Effect.timeout("2 seconds"))
      expect(final.receipt).toMatchObject({ status: "completed", run: started.run, output: "Review complete" })
      yield* Deferred.await(completion).pipe(Effect.timeout("2 seconds"))
      const pending = (yield* sessions.inbox(parent.id)).filter((item) => item.type === "synthetic")
      expect(pending).toHaveLength(1)
      expect(pending[0]?.type === "synthetic" && pending[0].payload.text).toContain("Review complete")
    }),
  )

  it.live("preserves a pending descendant report before a recovered continuation", () => Effect.gen(function* () {
    const { sessions, host, input, parent, llm } = yield* admissionFixture
    yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
    const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "recover-report", target: { kind: "create" } })
    const primary = yield* llm.gate()
    yield* Effect.addFinalizer(() => primary.release)
    const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "initial" }, delivery: "queue", mode: "background", completion: "none" })
    if (!started.run) throw new Error("Native start omitted its run")
    const run = started.run
    yield* primary.started.pipe(Effect.timeout("2 seconds"))
    const descendant = yield* sessions.create({ parentID: prepared.childSessionID, agent: input.agent, model: input.model })
    const jobs = yield* Job.Service
    yield* SubagentCompletion.deliver(sessions, jobs, { status: "completed", output: "descendant result",
      recovery: { kind: "subagent", parentSessionID: prepared.childSessionID, childSessionID: descendant.id, agent: input.agent, description: "descendant" } })
    const fallback = yield* llm.gate()
    yield* Effect.addFinalizer(() => fallback.release)
    const owner = { pluginID: "lifetime-owner", lifetime: "pending-report" }
    expect(yield* sessions.recover({ sessionID: prepared.childSessionID, owner }, (boundaryID) => Effect.gen(function* () {
      expect(yield* sessions.continueAfterFailure({ sessionID: prepared.childSessionID, boundaryID, id: SessionMessage.ID.create(), text: "recovery", recovery: owner })).toBe("admitted")
      return true
    }))).toBe(true)
    yield* fallback.started.pipe(Effect.timeout("2 seconds"))
    yield* fallback.release
    expect((yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("2 seconds"))).receipt).toMatchObject({ status: "completed", run })
    const synthetic = (yield* sessions.context(prepared.childSessionID)).filter((message) => message.type === "synthetic")
    expect(synthetic.map((message) => message.type === "synthetic" && message.text)).toEqual([expect.stringContaining("descendant result"), "recovery"])
  }))

  it.live("preserves a prior generation-owned steer before a recovered continuation", () => Effect.gen(function* () {
    const { sessions, host, input, parent, llm } = yield* admissionFixture
    yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
    const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "recover-steer-first", target: { kind: "create" } })
    const primary = yield* llm.gate()
    yield* Effect.addFinalizer(() => primary.release)
    const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "initial" }, delivery: "queue", mode: "background", completion: "none" })
    if (!started.run) throw new Error("Native start omitted its run")
    const run = started.run
    yield* primary.started.pipe(Effect.timeout("2 seconds"))
    const followUp = yield* host.experimental.subagent.prepare({ ...input, admissionID: "recover-steer-second", target: { kind: "existing", sessionID: prepared.childSessionID } })
    const steered = yield* host.experimental.subagent.start({ admissionID: followUp.admissionID, prompt: { text: "steer before stall" }, delivery: "steer", mode: "background", completion: "none" })
    expect(steered.run).toEqual(run)
    const fallback = yield* llm.gate()
    yield* Effect.addFinalizer(() => fallback.release)
    const owner = { pluginID: "lifetime-owner", lifetime: "pending-steer" }
    expect(yield* sessions.recover({ sessionID: prepared.childSessionID, owner }, (boundaryID) => Effect.gen(function* () {
      expect(yield* sessions.continueAfterFailure({ sessionID: prepared.childSessionID, boundaryID, id: SessionMessage.ID.create(), text: "recovery", recovery: owner })).toBe("admitted")
      return true
    }))).toBe(true)
    yield* fallback.started.pipe(Effect.timeout("2 seconds"))
    yield* fallback.release
    expect((yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("2 seconds"))).receipt).toMatchObject({ status: "completed", run })
    const context = yield* sessions.context(prepared.childSessionID)
    const trailing = context.filter((message) => message.type === "user" || message.type === "synthetic").map((message) => message.text)
    expect(trailing).toEqual(["initial", "steer before stall", "recovery"])
  }))

  it.live("reports the outcome of a continuation that runs after the delegated run failed", () => Effect.gen(function* () {
    // given
    const { sessions, host, input, parent, llm } = yield* admissionFixture
    yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
    const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "continue-after-failure", target: { kind: "create" } })
    yield* llm.push(TestLLM.failAfter(new AIError({ reason: new AIError.InvalidRequest({ message: "Individual quota reached" }) })))
    // A runtime fallback continues the child after its run failed, before the job observes the settled child.
    const execution = yield* SessionExecution.Service
    const recovery = execution.recovery
    let continued = false
    const observer = spyOn(execution, "recovery").mockImplementation((sessionID, generation) => Effect.gen(function* () {
      const [newest] = yield* sessions.messages({ sessionID, order: "desc", limit: 1 }).pipe(Effect.orDie)
      if (!continued && sessionID === prepared.childSessionID && newest?.type === "idle") {
        continued = true
        yield* sessions.prompt({ sessionID, text: "Continue the existing task after the model failure." })
      }
      return yield* recovery(sessionID, generation)
    }))
    yield* Effect.addFinalizer(() => Effect.sync(() => observer.mockRestore()))

    // when
    const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "inspect" }, delivery: "queue", mode: "background", completion: "none" })
    if (!started.run) throw new Error("Native start omitted its run")
    const final = yield* host.experimental.subagent.wait({ run: started.run }).pipe(Effect.timeout("2 seconds"))

    // then
    expect(continued).toBe(true)
    expect(final.receipt).toMatchObject({ status: "completed", run: started.run, output: "Review complete" })
  }))

  for (const scenario of ["ordinary", "cancel", "dispose", "decline", "throw", "stale", "newer", "public-spoof", "pending-user", "late-report", "late-steer", "queued-report", "queued-steer"] as const) {
    it.live(`terminates the original delegated generation after ${scenario} without delayed revival`, () => Effect.gen(function* () {
      const { sessions, host, input, parent, llm } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: scenario, target: { kind: "create" } })
      const primary = yield* llm.gate()
      yield* Effect.addFinalizer(() => primary.release)
      const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: scenario }, delivery: "queue", mode: "background", completion: "none" })
      if (!started.run) throw new Error("Native start omitted its run")
      const run = started.run
      yield* primary.started.pipe(Effect.timeout("2 seconds"))
      if (scenario === "public-spoof") {
        const forged = { sessionID: prepared.childSessionID, id: SessionMessage.ID.make("msg_subagent_forged"), text: "forged", metadata: { source: "subagent" }, origin: "subagent-report", resume: false }
        yield* sessions.synthetic(forged)
        const replay = yield* sessions.report(forged)
        expect(replay.payload.origin).toBeUndefined()
      }
      if (scenario === "pending-user") yield* sessions.prompt({ sessionID: prepared.childSessionID, text: "user input", resume: false })
      if (scenario === "queued-report") yield* sessions.report({ sessionID: prepared.childSessionID, text: "queued report", delivery: "queue", resume: false })
      if (scenario === "queued-steer") {
        const queued = yield* host.experimental.subagent.prepare({ ...input, admissionID: `${scenario}-queued`, target: { kind: "existing", sessionID: prepared.childSessionID } })
        yield* host.experimental.subagent.start({ admissionID: queued.admissionID, prompt: { text: "queued follow-up" }, delivery: "queue", mode: "background", completion: "none" })
      }
      const newer = scenario === "newer" || scenario === "late-steer" ? yield* llm.gate() : undefined
      if (newer) yield* Effect.addFinalizer(() => newer.release)
      const owner = { pluginID: "lifetime-owner", lifetime: scenario }
      if (scenario === "ordinary") {
        yield* sessions.interrupt(prepared.childSessionID)
        yield* sessions.wait(prepared.childSessionID)
      } else {
        const result = yield* sessions.recover({ sessionID: prepared.childSessionID, owner }, (boundaryID) => Effect.gen(function* () {
          if (scenario === "throw") return yield* Effect.fail(new Error("fallback lookup failed"))
          if (scenario === "decline") return false
          if (scenario === "cancel") yield* sessions.interrupt(prepared.childSessionID)
          if (scenario === "dispose") yield* sessions.closeRecovery(owner)
          if (scenario === "stale") yield* sessions.synthetic({ sessionID: prepared.childSessionID, text: "newer input", resume: false })
          if (scenario === "late-report") yield* sessions.report({ sessionID: prepared.childSessionID, text: "later report", resume: false })
          if (scenario === "late-steer") {
            const late = yield* host.experimental.subagent.prepare({ ...input, admissionID: `${scenario}-follow-up`, target: { kind: "existing", sessionID: prepared.childSessionID } })
            yield* host.experimental.subagent.start({ admissionID: late.admissionID, prompt: { text: "late steer" }, delivery: "steer", mode: "background", completion: "none" })
            if (newer) yield* newer.started.pipe(Effect.timeout("2 seconds"))
          }
          if (scenario === "newer" && newer) {
            yield* sessions.synthetic({ sessionID: prepared.childSessionID, text: "newer execution" })
            yield* newer.started.pipe(Effect.timeout("2 seconds"))
          }
          expect(yield* sessions.continueAfterFailure({ sessionID: prepared.childSessionID, boundaryID, id: SessionMessage.ID.create(), text: "late fallback", recovery: owner })).toBe("stale")
          return false
        })).pipe(Effect.exit)
        expect(result._tag).toBe(scenario === "throw" ? "Failure" : "Success")
      }
      if (newer) {
        const execution = yield* SessionExecution.Service
        expect(yield* execution.isActive(prepared.childSessionID)).toBe(true)
        yield* newer.release
      }
      const final = yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("2 seconds"))
      expect(final.receipt.status).toBe(scenario === "ordinary" || scenario === "cancel" ? "cancelled" : "error")
      if (scenario === "throw") expect(final.receipt.error).toContain("fallback lookup failed")
      if (scenario === "stale") expect((yield* sessions.inbox(prepared.childSessionID)).map((item) => item.type === "synthetic" && item.payload.text)).toEqual(["newer input"])
      expect(yield* sessions.inbox(parent.id)).toEqual([])
    }))
  }

  for (const committed of [false, true]) {
    it.live(`reconciles a restarted ${committed ? "committed" : "abandoned"} recovery without replaying a plugin callback`, () => Effect.gen(function* () {
      const { sessions, host, input, parent, llm } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: `restart-${committed}`, target: { kind: "create" } })
      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "restart recovery" }, delivery: "queue", mode: "background", completion: "none" })
      if (!started.run) throw new Error("Native start omitted its run")
      const run = started.run
      yield* gate.started.pipe(Effect.timeout("2 seconds"))
      yield* host.experimental.subagent.cancel({ run })
      yield* sessions.wait(prepared.childSessionID)
      yield* gate.release
      const kv = yield* KV.Service
      const journal = yield* SessionInterruptJournal.make(kv)
      const owner = { pluginID: "lifetime-owner", lifetime: "dead-plugin" }
      const attempt = yield* journal.begin(prepared.childSessionID, owner, run.generation)
      if (!attempt) throw new Error("Recovery attempt was not recorded")
      if (committed) {
        yield* sessions.synthetic({ sessionID: prepared.childSessionID, text: "durable accepted successor", resume: false })
        yield* journal.commit(attempt)
      }
      const restartedScope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(restartedScope, Exit.void))
      const restarted = Context.get(yield* Layer.buildWithScope(Layer.fresh(SessionExecution.layer), restartedScope), SessionExecution.Service)
      expect(yield* restarted.recovery(prepared.childSessionID, run.generation).pipe(Effect.exit, Effect.map((result) => result._tag))).toBe(committed ? "Success" : "Failure")
      if (committed) {
        yield* restarted.resume(prepared.childSessionID).pipe(Effect.timeout("2 seconds"))
        expect((yield* sessions.get(prepared.childSessionID)).outcome).toBe("succeeded")
      } else {
        expect((yield* sessions.get(prepared.childSessionID)).outcome).toBe("failed")
        expect(yield* llm.requests()).toHaveLength(1)
      }
    }))
  }

  it.live("keeps owner cancellation final when recovery commits before its successor wake", () => Effect.gen(function* () {
    const { sessions, host, input, parent, llm, bus } = yield* admissionFixture
    yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
    const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "commit-before-wake", target: { kind: "create" } })
    const primary = yield* llm.gate()
    yield* Effect.addFinalizer(() => primary.release)
    const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "commit race" }, delivery: "queue", mode: "background", completion: "parent" })
    if (!started.run) throw new Error("Native start omitted its run")
    const run = started.run
    yield* primary.started.pipe(Effect.timeout("2 seconds"))
    const fallback = yield* llm.gate()
    yield* Effect.addFinalizer(() => fallback.release)
    const committed = yield* Deferred.make<void>()
    const release = yield* Deferred.make<void>()
    yield* Effect.addFinalizer(() => Deferred.succeed(release, undefined))
    const publishAll = bus.publishAll
    let hold = true
    const publication: Bus.Interface["publishAll"] = (events) => publishAll(events).pipe(Effect.tap((published) => {
      if (!hold || !published.some((event) => event.type === SessionEvent.InboxEnqueued.type && event.durable?.aggregateID === prepared.childSessionID)) return Effect.void
      hold = false
      return Deferred.succeed(committed, undefined).pipe(Effect.andThen(Deferred.await(release)))
    }))
    const spy = spyOn(bus, "publishAll").mockImplementation(publication)
    yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()))
    const owner = { pluginID: "lifetime-owner", lifetime: "commit-race" }
    const recovering = yield* sessions.recover({ sessionID: prepared.childSessionID, owner }, (boundaryID) => sessions.continueAfterFailure({ sessionID: prepared.childSessionID, boundaryID, id: SessionMessage.ID.create(), text: "accepted successor", recovery: owner }).pipe(Effect.as(true))).pipe(Effect.forkChild({ startImmediately: true }))
    yield* Deferred.await(committed).pipe(Effect.timeout("2 seconds"))
    const cancelling = yield* host.experimental.subagent.cancel({ run }).pipe(Effect.forkChild({ startImmediately: true }))
    yield* Deferred.succeed(release, undefined)
    expect((yield* Fiber.join(cancelling).pipe(Effect.timeout("2 seconds"))).status).toBe("cancelled")
    yield* Fiber.join(recovering).pipe(Effect.timeout("2 seconds"))
    const execution = yield* SessionExecution.Service
    yield* execution.awaitIdle(prepared.childSessionID).pipe(Effect.timeout("2 seconds"))
    expect((yield* host.experimental.subagent.get({ run }))?.status).toBe("cancelled")
    expect(yield* sessions.inbox(parent.id)).toEqual([])
  }))

  it.live("cancels a pending native permission request without a reply or child execution", () => Effect.gen(function* () {
      const { sessions, host, input, bus, parent } = yield* admissionFixture
      const waitingApproval = yield* Deferred.make<Permission.Request>()
      yield* bus.listen((event) => {
        if (event.type !== Permission.Event.Asked.type) return Effect.void
        const request = Schema.decodeUnknownSync(Schema.toType(Permission.Request))(event.data)
        if (request.sessionID !== parent.id) return Effect.void
        return Deferred.succeed(waitingApproval, request).pipe(Effect.asVoid)
      })
      const preparing = yield* host.experimental.subagent.prepare({ ...input, admissionID: "cancel-during-approval", target: { kind: "create" } }).pipe(Effect.forkChild({ startImmediately: true }))
      yield* Effect.raceFirst(
        Deferred.await(waitingApproval),
        Fiber.join(preparing).pipe(Effect.flatMap((receipt) => Effect.fail(new Error(`Preparation finished before approval: ${receipt.status}`)))),
      ).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Native permission request was not emitted")) }))
      const cancelled = yield* host.experimental.subagent.cancel({ admissionID: "cancel-during-approval" })
      expect(cancelled.status).toBe("cancelled")
      const settled = yield* Fiber.join(preparing).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Cancellation did not release the native permission waiter")) }))
      expect(settled.status).toBe("cancelled")
      expect(yield* host.permission.forSession(parent.id)).toEqual([])
      expect((yield* sessions.get(cancelled.childSessionID).pipe(Effect.result))._tag).toBe("Failure")
  }))

  it.live("records an owner cancellation without waking the parent while other cancellations still notify", () =>
    Effect.gen(function* () {
      const { sessions, host, input, bus, parent, llm } = yield* admissionFixture
      yield* bus.listen((event) => {
        if (event.type !== Permission.Event.Asked.type) return Effect.void
        const request = Schema.decodeUnknownSync(Schema.toType(Permission.Request))(event.data)
        if (request.sessionID !== parent.id) return Effect.void
        return host.permission.reply({ requestID: request.id, reply: "always" }).pipe(Effect.orDie)
      })
      const jobs = yield* Job.Service
      const notified = yield* Deferred.make<string>()
      yield* bus.listen((event) => {
        if (event.type !== SessionEvent.InboxEnqueued.type) return Effect.void
        const data = event.data as { sessionID: string; item: { type: string; payload: { metadata?: { childID?: string } } } }
        if (data.sessionID !== parent.id || data.item.type !== "synthetic") return Effect.void
        return Deferred.succeed(notified, data.item.payload.metadata?.childID ?? "").pipe(Effect.asVoid)
      })
      const held = Effect.fn(function* (admissionID: string) {
        yield* host.experimental.subagent.prepare({ ...input, admissionID, target: { kind: "create" } }).pipe(Effect.timeout("2 seconds"))
        const gate = yield* llm.gate()
        yield* Effect.addFinalizer(() => gate.release)
        const started = yield* host.experimental.subagent.start({ admissionID, prompt: { text: admissionID }, delivery: "queue", mode: "background", completion: "parent" })
        yield* gate.started.pipe(Effect.timeout("2 seconds"))
        if (started.run === undefined) throw new Error("Native start omitted its run reference")
        return started.run
      })

      // The owning plugin cancels: the outcome stays on the durable admission, its notification is consumed, and the
      // parent gets no completion wake.
      const owned = yield* held("owner-cancel")
      // A genuine timeout on the still-running job keeps reporting timedOut.
      expect(yield* host.experimental.subagent.wait({ run: owned, timeout: 0 }).pipe(Effect.map((result) => [result.receipt.status, result.timedOut])))
        .toEqual(["running", true])
      // A waiter that read the running entry is held at the Job wait until the owner cancel has stamped the entry
      // and consumed the Job, the worst interleaving for a wait that is in flight at cancel time.
      const blocked = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      yield* Effect.addFinalizer(() => Deferred.succeed(release, undefined))
      const jobWait = jobs.wait
      const spy = spyOn(jobs, "wait").mockImplementation((request) =>
        request.timeout === undefined && request.id === owned.childSessionID
          ? Deferred.succeed(blocked, undefined).pipe(Effect.andThen(Deferred.await(release)), Effect.andThen(jobWait(request)))
          : jobWait(request))
      yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()))
      const waiting = yield* host.experimental.subagent.wait({ run: owned }).pipe(Effect.forkChild({ startImmediately: true }))
      yield* Deferred.await(blocked).pipe(Effect.timeout("2 seconds"))
      expect((yield* host.experimental.subagent.cancel({ run: owned })).status).toBe("cancelled")
      yield* Deferred.succeed(release, undefined)
      expect(yield* Fiber.join(waiting).pipe(Effect.timeout("2 seconds"), Effect.map((result) => [result.receipt.status, result.timedOut])))
        .toEqual(["cancelled", false])
      spy.mockRestore()
      // A wait issued after the cancel also returns the durable terminal receipt.
      expect(yield* host.experimental.subagent.wait({ run: owned }).pipe(Effect.timeout("2 seconds"), Effect.map((result) => [result.receipt.status, result.timedOut])))
        .toEqual(["cancelled", false])
      expect((yield* host.experimental.subagent.get({ run: owned }))?.status).toBe("cancelled")
      expect((yield* jobs.pendingBackground).some((item) => item.recovery.kind === "subagent" && item.recovery.generation === owned.generation)).toBe(false)

      // Any other cancellation of a background child keeps today's completion wake. Its notification arrives
      // after the owner cancellation's observer already decided, so it is the first and only parent synthetic.
      const other = yield* held("job-cancel")
      yield* jobs.cancel(other.childSessionID, other.generation)
      expect(yield* Deferred.await(notified).pipe(Effect.timeout("2 seconds"))).toBe(other.childSessionID)
      const synthetics = (yield* sessions.inbox(parent.id)).filter((item) => item.type === "synthetic")
      expect(synthetics.map((item) => item.type === "synthetic" && item.payload.metadata?.childID)).toEqual([other.childSessionID])
    }),
  )

  it.live("keeps an adopted active period silent on owner cancellation but reports a later ordinary period", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm, bus } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const child = yield* sessions.create({ parentID: parent.id, agent: input.agent, model: input.model, title: "adopted" })
      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      yield* sessions.prompt({ sessionID: child.id, text: "existing work" })
      yield* gate.started.pipe(Effect.timeout("2 seconds"))
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "adopt-active", target: { kind: "existing", sessionID: child.id } })
      const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "follow-up" }, delivery: "steer", mode: "background", completion: "parent" })
      if (!started.run) throw new Error("Native start omitted its run")
      const jobs = yield* Job.Service
      const reportStarted = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      yield* Effect.addFinalizer(() => Deferred.succeed(release, undefined))
      const prepareReport = jobs.prepareSubagentReport
      const spy = spyOn(jobs, "prepareSubagentReport").mockImplementation((...args) =>
        Deferred.succeed(reportStarted, undefined).pipe(Effect.andThen(Deferred.await(release)), Effect.andThen(prepareReport(...args))),
      )
      yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()))
      expect((yield* host.experimental.subagent.cancel({ run: started.run })).status).toBe("cancelled")
      yield* Deferred.await(reportStarted).pipe(Effect.timeout("2 seconds"))
      yield* Deferred.succeed(release, undefined)
      yield* sessions.wait(child.id).pipe(Effect.timeout("2 seconds"))
      spy.mockRestore()
      expect(yield* sessions.inbox(parent.id)).toEqual([])
      const notified = yield* Deferred.make<void>()
      yield* bus.listen((event) => event.type === SessionEvent.InboxEnqueued.type && event.durable?.aggregateID === parent.id
        ? Deferred.succeed(notified, undefined).pipe(Effect.asVoid) : Effect.void)
      yield* gate.release
      yield* sessions.prompt({ sessionID: child.id, text: "ordinary follow-up" })
      yield* Deferred.await(notified).pipe(Effect.timeout("2 seconds"))
      const notices = (yield* sessions.inbox(parent.id)).filter((item) => item.type === "synthetic")
      expect(notices).toHaveLength(1)
      expect(notices[0]?.type === "synthetic" && notices[0].payload.text).toContain('state="completed"')
    }),
  )

  it.live("reports an adopted active period once when another caller cancels its job", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent, llm, bus } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const child = yield* sessions.create({ parentID: parent.id, agent: input.agent, model: input.model, title: "adopted" })
      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      yield* sessions.prompt({ sessionID: child.id, text: "existing work" })
      yield* gate.started.pipe(Effect.timeout("2 seconds"))
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "adopt-job-cancel", target: { kind: "existing", sessionID: child.id } })
      const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "follow-up" }, delivery: "steer", mode: "background", completion: "parent" })
      if (!started.run) throw new Error("Native start omitted its run")
      const nativeNotice = yield* Deferred.make<void>()
      const notificationID = `msg_subagent_${started.run.generation}`
      yield* bus.listen((event) => {
        if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
        const data = Schema.decodeUnknownSync(Schema.toType(SessionEvent.InboxEnqueued.data))(event.data)
        return data.inboxID === notificationID ? Deferred.succeed(nativeNotice, undefined).pipe(Effect.asVoid) : Effect.void
      })
      const jobs = yield* Job.Service
      yield* jobs.cancel(child.id, started.run.generation).pipe(Effect.timeout("2 seconds"))
      yield* sessions.wait(child.id).pipe(Effect.timeout("2 seconds"))
      yield* Deferred.await(nativeNotice).pipe(Effect.timeout("2 seconds"))
      yield* gate.release
      yield* sessions.wait(parent.id).pipe(Effect.timeout("2 seconds"))
      const pending = (yield* sessions.inbox(parent.id)).filter((item) => item.type === "synthetic")
      const delivered = (yield* sessions.context(parent.id)).filter((item) => item.type === "synthetic")
      expect([...pending, ...delivered]).toHaveLength(1)
    }),
  )

  it.live("joins steering admitted during final settlement and rejects stale cancellation of a successor", () =>
    Effect.gen(function* () {
      const { sessions, host, input, bus, parent, llm, invokingMessageID } = yield* admissionFixture
      let approvals = 0
      yield* bus.listen((event) => {
        if (event.type !== Permission.Event.Asked.type) return Effect.void
        const request = Schema.decodeUnknownSync(Schema.toType(Permission.Request))(event.data)
        if (request.sessionID !== parent.id) return Effect.void
        approvals++
        return host.permission.reply({ requestID: request.id, reply: "once" }).pipe(Effect.orDie)
      })
      const first = yield* host.experimental.subagent.prepare({ ...input, admissionID: "first", target: { kind: "create" } }).pipe(Effect.timeout("2 seconds"))
      expect(approvals).toBe(1)
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "deny" }, { action: "call_omo_agent", resource: "reviewer", effect: "allow" }] })
      expect((yield* host.experimental.subagent.start({ admissionID: first.admissionID, prompt: { text: "denied" }, delivery: "queue", mode: "background", completion: "none" }).pipe(Effect.result))._tag).toBe("Failure")
      expect(yield* sessions.inbox(first.childSessionID)).toEqual([])
      const explore = yield* host.experimental.subagent.prepare({ ...input, admissionID: "omo-agent", invocation: { kind: "tool", agent: Agent.ID.make("build"), messageID: invokingMessageID, toolCallID: "omo-agent-call" }, target: { kind: "create" } })
      expect(explore.status).toBe("prepared")
      yield* host.experimental.subagent.cancel({ admissionID: explore.admissionID })
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "ask" }] })
      const finishing = yield* Deferred.make<void>()
      const finishRelease = yield* Deferred.make<void>()
      yield* Effect.addFinalizer(() => Deferred.succeed(finishRelease, undefined))
      let hold = true
      const publish = bus.publish
      const pauseAfterCommit: Bus.Interface["publish"] = (definition, data, options) => publish(definition, data, options).pipe(Effect.tap((event) => {
        if (!hold || event.type !== SessionEvent.Execution.Succeeded.type || event.durable?.aggregateID !== first.childSessionID) return Effect.void
        hold = false
        return Deferred.succeed(finishing, undefined).pipe(Effect.andThen(Deferred.await(finishRelease)))
      }))
      const publication = spyOn(bus, "publish").mockImplementation(pauseAfterCommit)
      yield* Effect.addFinalizer(() => Effect.sync(() => publication.mockRestore()))
      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      const started = yield* host.experimental.subagent.start({ admissionID: first.admissionID, prompt: { text: "first" }, delivery: "queue", mode: "background", completion: "none" }).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Initial native start did not return")) }))
      yield* gate.started.pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Initial child did not reach the model gate")) }))
      yield* gate.release
      yield* Deferred.await(finishing).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Child did not reach durable final settlement")) }))
      const second = yield* host.experimental.subagent.prepare({ ...input, admissionID: "second", target: { kind: "existing", sessionID: first.childSessionID } }).pipe(Effect.timeout("2 seconds"))
      const steeringGate = yield* llm.gate()
      yield* Effect.addFinalizer(() => steeringGate.release)
      const steered = yield* host.experimental.subagent.start({ admissionID: second.admissionID, promptID: SessionMessage.ID.create(), prompt: { text: "steer" }, delivery: "steer", mode: "background", completion: "none" }).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Steering admission did not return")) }))
      expect(steered.run).toEqual(started.run)
      yield* Deferred.succeed(finishRelease, undefined)
      if (started.run === undefined) throw new Error("Native start omitted its run reference")
      yield* steeringGate.started.pipe(Effect.timeout("2 seconds"))
      expect((yield* host.experimental.subagent.wait({ run: started.run, timeout: 0 })).timedOut).toBe(true)
      yield* steeringGate.release
      const completed = yield* host.experimental.subagent.wait({ run: started.run }).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Joined generation did not complete")) }))
      expect(completed.receipt.status).toBe("completed")
      expect((yield* sessions.context(parent.id)).filter((message) => message.type === "synthetic")).toEqual([])
      const third = yield* host.experimental.subagent.prepare({ ...input, admissionID: "third", target: { kind: "existing", sessionID: first.childSessionID } })
      const admissions = yield* SubagentAdmissionStore.Service
      const entry = yield* admissions.get("lifetime-owner", third.admissionID)
      if (entry === undefined || third.promptID === undefined) throw new Error("Prepared admission was not durable")
      const recoveredRun = { childSessionID: third.childSessionID, generation: "recovered-successor" }
      yield* admissions.put({ ...entry, status: "accepted", generation: recoveredRun.generation, start: {
        promptID: third.promptID, prompt: { text: "successor" }, delivery: "queue", mode: "background", completion: "none",
      } })
      const restart = yield* SessionRestart.Service
      yield* restart.resumeSuspendedSessions
      const execution = yield* SessionExecution.Service
      expect(yield* execution.isActive(third.childSessionID)).toBe(false)
      const nextGate = yield* llm.gate()
      yield* Effect.addFinalizer(() => nextGate.release)
      const replay = yield* host.experimental.subagent.start({ admissionID: third.admissionID, prompt: { text: "ignored replay" }, delivery: "queue", mode: "background", completion: "none" })
      expect(replay.status).toBe("accepted")
      const successor = yield* host.experimental.subagent.ready({ run: recoveredRun })
      yield* nextGate.started.pipe(Effect.timeout("2 seconds"))
      expect(successor.run?.generation).not.toBe(started.run.generation)
      yield* host.experimental.subagent.cancel({ run: started.run })
      expect((yield* host.experimental.subagent.get({ admissionID: third.admissionID }))?.status).toBe("running")
      yield* nextGate.release
      if (successor.run === undefined) throw new Error("Native successor omitted its run reference")
      expect((yield* host.experimental.subagent.wait({ run: successor.run }).pipe(Effect.timeout("2 seconds"))).receipt.status).toBe("completed")
      expect(approvals).toBe(3)
    }),
  )

  it.live("does not hold the admission serializer while a native join waits for settlement", () =>
    Effect.gen(function* () {
      const { host, input, parent, llm, bus } = yield* admissionFixture
      const sessions = yield* Session.Service
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const finishing = yield* Deferred.make<void>()
      const finishRelease = yield* Deferred.make<void>()
      yield* Effect.addFinalizer(() => Deferred.succeed(finishRelease, undefined))
      let hold = true
      const publish = bus.publish
      const pauseAfterCommit: Bus.Interface["publish"] = (definition, data, options) =>
        publish(definition, data, options).pipe(
          Effect.tap((event) => {
            if (!hold || event.type !== SessionEvent.Execution.Succeeded.type) return Effect.void
            hold = false
            return Deferred.succeed(finishing, undefined).pipe(Effect.andThen(Deferred.await(finishRelease)))
          }),
        )
      const publication = spyOn(bus, "publish").mockImplementation(pauseAfterCommit)
      yield* Effect.addFinalizer(() => Effect.sync(() => publication.mockRestore()))

      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "serializer-wait", target: { kind: "create" } })
      const started = yield* host.experimental.subagent.start({
        admissionID: prepared.admissionID,
        prompt: { text: "first" },
        delivery: "queue",
        mode: "background",
        completion: "none",
      })
      if (started.run === undefined) throw new Error("Native start omitted its run")
      yield* gate.started.pipe(Effect.timeout("2 seconds"))
      yield* gate.release
      yield* Deferred.await(finishing).pipe(Effect.timeout("2 seconds"))

      const jobs = yield* Job.Service
      const waitEntered = yield* Deferred.make<void>()
      const wait = jobs.wait
      const waiting = spyOn(jobs, "wait").mockImplementation((request) => {
        if (request.id === started.run?.childSessionID && request.generation === started.run?.generation)
          return Deferred.succeed(waitEntered, undefined).pipe(Effect.andThen(wait(request)))
        return wait(request)
      })
      yield* Effect.addFinalizer(() => Effect.sync(() => waiting.mockRestore()))

      const subagents = yield* SubagentJob.Service
      const pending = yield* subagents
        .start({
          kind: "subagent",
          parentSessionID: parent.id,
          childSessionID: started.run.childSessionID,
          agent: "reviewer",
          description: "native join",
        })
        .pipe(Effect.forkChild({ startImmediately: true }))
      yield* Deferred.await(waitEntered).pipe(Effect.timeout("2 seconds"))

      const admissions = yield* SubagentAdmissionStore.Service
      const released = yield* admissions.serialized(Effect.succeed(true)).pipe(Effect.timeoutOption("200 millis"))
      expect(released._tag).toBe("Some")

      yield* Fiber.interrupt(pending)
      yield* Deferred.succeed(finishRelease, undefined)
    }),
  )

  it.live("runs, finds and cancels a delegated generation without scanning the admission history", () =>
    Effect.gen(function* () {
      const { sessions, host, input, parent } = yield* admissionFixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const delegate = Effect.fnUntraced(function* (admissionID: string) {
        yield* host.experimental.subagent.prepare({ ...input, admissionID, target: { kind: "create" } })
        const receipt = yield* host.experimental.subagent.start({
          admissionID, prompt: { text: admissionID }, delivery: "queue", mode: "foreground", completion: "none",
        })
        if (!receipt.run) throw new Error("Native start omitted its run")
        return { ...receipt, run: receipt.run }
      })
      const history = yield* delegate("history")
      const kv = yield* KV.Service
      const scan = spyOn(kv, "scan")
      yield* Effect.addFinalizer(() => Effect.sync(() => scan.mockRestore()))

      const current = yield* delegate("current")
      expect(current.status).toBe("completed")
      expect((yield* host.experimental.subagent.get({ run: history.run }))?.admissionID).toBe("history")
      expect((yield* host.experimental.subagent.get({ run: current.run }))?.admissionID).toBe("current")
      expect(yield* host.experimental.subagent.get({ run: { ...current.run, generation: history.run.generation } })).toBeUndefined()
      yield* host.experimental.subagent.cancel({ run: current.run })
      expect(scan.mock.calls.filter(([options]) => options.prefix.startsWith("native-subagent:"))).toEqual([])
    }),
  )

  it.live("anchors primary team members to an authentic provisioning tool and revokes later authority", () =>
    Effect.gen(function* () {
      const { sessions, host, input, bus, parent, invokingMessageID } = yield* admissionFixture
      let approvals = 0
      yield* bus.listen((event) => {
        if (event.type !== Permission.Event.Asked.type) return Effect.void
        const request = Schema.decodeUnknownSync(Schema.toType(Permission.Request))(event.data)
        if (request.sessionID !== parent.id) return Effect.void
        approvals++
        return host.permission.reply({ requestID: request.id, reply: "once" }).pipe(Effect.orDie)
      })
      yield* bus.publish(SessionEvent.Tool.Input.Started, { sessionID: parent.id, assistantMessageID: invokingMessageID, id: "team-add-call", name: "team_add_member" })
      const build = Agent.ID.make("build")
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "build", effect: "ask" }] })
      const team = { teamRunID: "run", member: "worker" }
      const member = { ...input, agent: build }
      const anchorInvocation = { kind: "tool" as const, agent: build, messageID: invokingMessageID, toolCallID: "team-add-call", team }

      expect((yield* host.experimental.subagent.prepare({ ...member, admissionID: "plain-primary", target: { kind: "create" } }).pipe(Effect.result))._tag).toBe("Failure")
      expect((yield* host.experimental.subagent.prepare({ ...member, admissionID: "forged-anchor", invocation: { ...anchorInvocation, toolCallID: "native-admission-call" }, target: { kind: "create" } }).pipe(Effect.result))._tag).toBe("Failure")
      const anchor = yield* host.experimental.subagent.prepare({ ...member, admissionID: "anchor", invocation: anchorInvocation, target: { kind: "create" } }).pipe(Effect.timeout("2 seconds"))
      expect(anchor.status).toBe("prepared")
      expect(approvals).toBe(1)
      expect((yield* host.experimental.subagent.start({ admissionID: anchor.admissionID, prompt: { text: "provision" }, delivery: "queue", mode: "background", completion: "parent" }).pipe(Effect.result))._tag).toBe("Failure")
      const provisioned = yield* host.experimental.subagent.start({ admissionID: anchor.admissionID, prompt: { text: "provision" }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
      expect(provisioned.status).toBe("completed")

      // Like OMO's resume, later generations pass the child's projected model, whose omitted variant reads as "default".
      const resumed = (yield* sessions.get(anchor.childSessionID)).model
      if (resumed === undefined) throw new Error("Provisioned child has no model")
      expect(resumed.variant).toBe(Model.VariantID.make("default"))
      const mailbox = (id: string, overrides: { readonly member?: string; readonly variant?: string } = {}) => host.experimental.subagent.prepare({
        ...member,
        model: overrides.variant === undefined ? resumed : { ...resumed, variant: Model.VariantID.make(overrides.variant) },
        admissionID: id,
        invocation: { kind: "team", agent: build, invocationID: id, teamRunID: team.teamRunID, member: overrides.member ?? team.member, provisioningAdmissionID: anchor.admissionID },
        target: { kind: "existing", sessionID: anchor.childSessionID },
      })
    const mail = yield* mailbox("mail-delivered").pipe(Effect.timeout("2 seconds"))
    const delivered = yield* host.experimental.subagent.start({
      admissionID: mail.admissionID,
      prompt: { text: "mailbox replay" },
      delivery: "steer",
      mode: "foreground",
      completion: "none",
    }).pipe(Effect.timeout("2 seconds"))
    expect(delivered.status).toBe("completed")
    expect(delivered.outputModel).toBeDefined()
    expect(yield* mailbox(mail.admissionID)).toEqual(delivered)
    expect((yield* mailbox("mail-1").pipe(Effect.timeout("2 seconds"))).status).toBe("prepared")
      expect((yield* mailbox("mail-other", { member: "other" }).pipe(Effect.result))._tag).toBe("Failure")
      expect(yield* mailbox("mail-variant", { variant: "missing" }).pipe(Effect.flip, Effect.map((error) => (error as { reason?: string }).reason)))
        .toBe("Unavailable subagent model or variant")
      expect(approvals).toBe(1)

      // The member still owns a background command, and its next turn has a parked notice.
      const jobs = yield* Job.Service
      yield* jobs.start({
        id: "sh_member",
        type: "shell",
        recovery: { kind: "shell", sessionID: anchor.childSessionID, shellID: "sh_member", command: "serve" },
        background: true,
        run: Effect.never,
      })
      yield* sessions.synthetic({ sessionID: anchor.childSessionID, text: "The server restarted", resume: false })

      const revoked = yield* host.experimental.subagent.cancel({ admissionID: anchor.admissionID })
      expect(revoked).toEqual({ ...provisioned, revoked: true })
      // Neither can wake the revoked member any more.
      expect(yield* jobs.get("sh_member")).toBeUndefined()
      expect(yield* jobs.pendingBackground).toEqual([])
      expect(yield* sessions.inbox(anchor.childSessionID)).toEqual([])
      expect(yield* host.experimental.subagent.cancel({ admissionID: anchor.admissionID })).toEqual(revoked)
      expect((yield* host.experimental.subagent.get({ admissionID: "mail-1" }))?.status).toBe("cancelled")
      // The default variant passes availability, so the revoked anchor itself is what rejects.
      expect(yield* mailbox("mail-2").pipe(Effect.flip, Effect.map((error) => (error as { reason?: string }).reason)))
        .toBe("Provisioning anchor revoked")
    }),
  )

  it.live("accepts a delegated skill batch atomically before start and reuses it without a second ask", () =>
    Effect.gen(function* () {
      const { sessions, host, input, bus, parent } = yield* admissionFixture
      let approvals = 0
      yield* bus.listen((event) => {
        if (event.type !== Permission.Event.Asked.type) return Effect.void
        const request = Schema.decodeUnknownSync(Schema.toType(Permission.Request))(event.data)
        if (request.sessionID !== parent.id) return Effect.void
        approvals++
        return host.permission.reply({ requestID: request.id, reply: "once" }).pipe(Effect.orDie)
      })
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "skill", resource: "review-guide", effect: "ask" }] })
      const skill = Skill.ID.make("review-guide")

      const partial = yield* host.experimental.subagent.prepare({ ...input, admissionID: "partial", target: { kind: "create" } })
      expect((yield* host.experimental.subagent.acceptSkills({ admissionID: partial.admissionID, skills: [{ skill, arguments: "a" }, { skill: Skill.ID.make("missing") }] }).pipe(Effect.result))._tag).toBe("Failure")
      expect(yield* sessions.skillActivations({ sessionID: partial.childSessionID })).toEqual([])
      expect((yield* host.experimental.subagent.start({ admissionID: partial.admissionID, prompt: { text: "partial" }, delivery: "queue", mode: "background", completion: "none" }).pipe(Effect.result))._tag).toBe("Failure")

      const prepared = yield* host.experimental.subagent.prepare({ ...input, admissionID: "skilled", target: { kind: "create" } })
      if (prepared.promptID === undefined) throw new Error("Prepared receipt omitted its prompt ID")
      const batch = [{ skill, arguments: "a" }, { skill, arguments: "b" }]
      const accepted = yield* host.experimental.subagent.acceptSkills({ admissionID: prepared.admissionID, skills: batch }).pipe(Effect.timeout("2 seconds"))
      expect(accepted.map((activation) => [activation.sessionID, activation.skill.id, activation.arguments, activation.source])).toEqual([
        [prepared.childSessionID, skill, "a", { kind: "prompt", messageID: prepared.promptID, selectionIndex: 0 }],
        [prepared.childSessionID, skill, "b", { kind: "prompt", messageID: prepared.promptID, selectionIndex: 1 }],
      ])
      expect(yield* host.experimental.subagent.acceptSkills({ admissionID: prepared.admissionID, skills: batch })).toEqual(accepted)
      expect((yield* host.experimental.subagent.acceptSkills({ admissionID: prepared.admissionID, skills: batch.slice(0, 1) }).pipe(Effect.result))._tag).toBe("Failure")
      const asked = approvals

      expect((yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "review", skills: [{ id: skill, arguments: "b" }, { id: skill, arguments: "a" }] }, delivery: "queue", mode: "background", completion: "none" }).pipe(Effect.result))._tag).toBe("Failure")
      const started = yield* host.experimental.subagent.start({ admissionID: prepared.admissionID, prompt: { text: "review", skills: batch.map((item) => ({ id: item.skill, arguments: item.arguments })) }, delivery: "queue", mode: "foreground", completion: "none" }).pipe(Effect.timeout("2 seconds"))
      expect(started.status).toBe("completed")
      expect(approvals).toBe(asked)
      expect(yield* sessions.skillActivations({ sessionID: prepared.childSessionID })).toEqual(accepted)
    }),
  )


  describe("admitted prompts", () => {
    const steering = Effect.fn(function* (name: string, completion: "parent" | "none") {
      const fixture = yield* admissionFixture
      const { sessions, host, input, parent, llm, bus } = fixture
      yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
      const reported = yield* Deferred.make<string>()
      const reports: string[] = []
      yield* bus.listen((event) => {
        if (event.type !== SessionEvent.InboxEnqueued.type || event.durable?.aggregateID !== parent.id) return Effect.void
        const data = event.data as { item: { type: string; payload: { text: string } } }
        if (data.item.type !== "synthetic") return Effect.void
        reports.push(data.item.payload.text)
        return Deferred.succeed(reported, data.item.payload.text).pipe(Effect.asVoid)
      })
      const first = yield* host.experimental.subagent.prepare({ ...input, admissionID: `${name}-first`, target: { kind: "create" } })
      const gate = yield* llm.gate()
      yield* Effect.addFinalizer(() => gate.release)
      const started = yield* host.experimental.subagent.start({ admissionID: first.admissionID, prompt: { text: "first" }, delivery: "queue", mode: "background", completion })
      if (started.run === undefined) throw new Error("Native start omitted its run")
      yield* gate.started.pipe(Effect.timeout("2 seconds"))
      const second = yield* host.experimental.subagent.prepare({ ...input, admissionID: `${name}-steer`, target: { kind: "existing", sessionID: first.childSessionID } })
      const steered = yield* host.experimental.subagent.start({ admissionID: second.admissionID, prompt: { text: "steer me" }, delivery: "steer", mode: "background", completion })
      expect(steered.run).toEqual(started.run)
      return { ...fixture, run: started.run, steer: second, reported, reports, gate }
    })
    const userRows = (sessions: Session.Interface, sessionID: Session.ID) =>
      sessions.inbox(sessionID).pipe(Effect.map((items) => items.filter((item) => item.type === "user")))

    it.live("cancels steering the child never read when its run is interrupted and reports it to the parent", () =>
      Effect.gen(function* () {
        const { sessions, host, run, steer, reported, reports, parent, gate } = yield* steering("interrupt", "parent")
        yield* sessions.interrupt(run.childSessionID)
        const report = yield* Deferred.await(reported).pipe(Effect.timeout("2 seconds"))
        // The fake model gate also blocks the parent after the report wakes it.
        yield* gate.release
        // One report per outcome: the note rides on it, and its state is the job's status.
        yield* sessions.wait(parent.id).pipe(Effect.timeout("2 seconds"))
        expect(reports).toEqual([report])
        expect(report).toContain('state="cancelled"')
        expect(report).toContain("Not delivered")
        expect(report).toContain("steer me")
        expect(yield* userRows(sessions, run.childSessionID)).toEqual([])
        expect((yield* host.experimental.subagent.get({ admissionID: steer.admissionID }))?.error).toContain("Not delivered")
      }),
    )

    it.live("cancels steering the child never read when recovery is declined and tells the sender through the receipt", () =>
      Effect.gen(function* () {
        const { sessions, host, run } = yield* steering("decline", "none")
        yield* sessions.recover({ sessionID: run.childSessionID, owner: { pluginID: "lifetime-owner", lifetime: "undelivered-decline" } }, () => Effect.succeed(false))
        const final = yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("2 seconds"))
        expect(final.receipt.status).toBe("error")
        expect(final.receipt.error).toContain("Not delivered")
        expect(final.receipt.error).toContain("steer me")
        expect(yield* userRows(sessions, run.childSessionID)).toEqual([])
      }),
    )

    it.live("still cancels and reports the unread prompts when the first caller of close is interrupted", () =>
      Effect.gen(function* () {
        const { sessions, run, reported } = yield* steering("close-abort", "parent")
        const subagents = yield* SubagentJob.Service
        const entered = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        yield* Effect.addFinalizer(() => Deferred.succeed(release, undefined))
        const cancelInbox = sessions.cancelInbox
        const spy = spyOn(sessions, "cancelInbox").mockImplementation((request) =>
          Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release)), Effect.andThen(cancelInbox(request))))
        yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()))
        // The first caller claims the generation's prompts while the job still runs, then is interrupted mid-cancel.
        const first = yield* subagents.settle({ id: run.childSessionID, generation: run.generation, status: "cancelled" }).pipe(Effect.forkChild({ startImmediately: true }))
        yield* Deferred.await(entered).pipe(Effect.timeout("2 seconds"))
        const interrupting = yield* Fiber.interrupt(first).pipe(Effect.forkChild({ startImmediately: true }))
        yield* Deferred.succeed(release, undefined)
        yield* Fiber.join(interrupting).pipe(Effect.timeout("2 seconds"))
        spy.mockRestore()
        // The job's own observer later asks for the same note and must still get it.
        yield* sessions.interrupt(run.childSessionID)
        const report = yield* Deferred.await(reported).pipe(Effect.timeout("2 seconds"))
        expect(report).toContain("Not delivered")
        expect(report).toContain("steer me")
        expect(yield* userRows(sessions, run.childSessionID)).toEqual([])
      }),
    )

    it.live("reports a native follow-up that joined a plugin generation only through the plugin owner's outcome", () =>
      Effect.gen(function* () {
        const { sessions, host, run, steer, parent, reported, reports } = yield* steering("native-join", "parent")
        const subagents = yield* SubagentJob.Service
        const nativeID = SessionMessage.ID.make("msg_subagent_native_join")
        yield* sessions.prompt({ id: nativeID, sessionID: run.childSessionID, text: "native follow-up" })
        const joined = yield* subagents.start({
          kind: "subagent",
          parentSessionID: parent.id,
          childSessionID: run.childSessionID,
          agent: "reviewer",
          description: "native join",
        }, nativeID)
        expect(joined.generation).toBe(run.generation)
        yield* sessions.interrupt(run.childSessionID)
        const report = yield* Deferred.await(reported).pipe(Effect.timeout("2 seconds"))
        yield* host.experimental.subagent.wait({ run }).pipe(Effect.timeout("2 seconds"))
        yield* sessions.wait(parent.id).pipe(Effect.timeout("2 seconds"))
        // One report, from the plugin owner's path, naming both unread prompts; the native join adds none.
        expect(reports).toEqual([report])
        expect(report).toContain("steer me")
        expect(report).toContain("native follow-up")
        expect((yield* host.experimental.subagent.get({ admissionID: steer.admissionID }))?.error).toContain("native follow-up")
        expect(yield* userRows(sessions, run.childSessionID)).toEqual([])
      }),
    )

    it.live("starts the next run for a queued prompt whose wake an interrupt claimed during final settlement", () =>
      Effect.gen(function* () {
        const { sessions, host, input, bus, parent, llm } = yield* admissionFixture
        yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })
        const finishing = yield* Deferred.make<void>()
        const finishRelease = yield* Deferred.make<void>()
        yield* Effect.addFinalizer(() => Deferred.succeed(finishRelease, undefined))
        let hold = true
        const publish = bus.publish
        const pauseAfterCommit: Bus.Interface["publish"] = (definition, data, options) => publish(definition, data, options).pipe(Effect.tap((event) => {
          if (!hold || event.type !== SessionEvent.Execution.Succeeded.type) return Effect.void
          hold = false
          return Deferred.succeed(finishing, undefined).pipe(Effect.andThen(Deferred.await(finishRelease)))
        }))
        const publication = spyOn(bus, "publish").mockImplementation(pauseAfterCommit)
        yield* Effect.addFinalizer(() => Effect.sync(() => publication.mockRestore()))
        const first = yield* host.experimental.subagent.prepare({ ...input, admissionID: "settling-first", target: { kind: "create" } })
        const gate = yield* llm.gate()
        yield* Effect.addFinalizer(() => gate.release)
        const started = yield* host.experimental.subagent.start({ admissionID: first.admissionID, prompt: { text: "first" }, delivery: "queue", mode: "background", completion: "none" })
        if (started.run === undefined) throw new Error("Native start omitted its run")
        yield* gate.started.pipe(Effect.timeout("2 seconds"))
        yield* gate.release
        yield* Deferred.await(finishing).pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Child did not reach durable final settlement")) }))
        const second = yield* host.experimental.subagent.prepare({ ...input, admissionID: "settling-queued", target: { kind: "existing", sessionID: first.childSessionID } })
        const queuedGate = yield* llm.gate()
        yield* Effect.addFinalizer(() => queuedGate.release)
        const queued = yield* host.experimental.subagent.start({ admissionID: second.admissionID, prompt: { text: "queued" }, delivery: "queue", mode: "background", completion: "none" })
        expect(queued.run).toEqual(started.run)
        // The interrupt lands in the settlement window and claims the wake that admission just rang.
        yield* sessions.interrupt(first.childSessionID)
        yield* Deferred.succeed(finishRelease, undefined)
        yield* queuedGate.started.pipe(Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new Error("Queued prompt did not start the next run")) }))
        yield* queuedGate.release
        const completed = yield* host.experimental.subagent.wait({ run: started.run }).pipe(Effect.timeout("2 seconds"))
        expect(completed.receipt.status).toBe("completed")
        expect(yield* userRows(sessions, first.childSessionID)).toEqual([])
      }),
    )

    it.live("holds a plugin-admitted subagent for a tracked shell and settles quietly on shell.remove without extra wake", () =>
      Effect.gen(function* () {
        const { sessions, host, input, parent, llm } = yield* admissionFixture
        const jobs = yield* Job.Service
        const subagent = host.experimental.subagent
        yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })

        // Case 1: quiet release without synthetic wake settles the held plugin subagent cleanly.
        const quietPrepared = yield* subagent.prepare({ ...input, admissionID: "tracked-quiet", target: { kind: "create" } })
        const firstGate = yield* llm.gate()
        yield* Effect.addFinalizer(() => firstGate.release)
        const quietRun = yield* subagent.start({
          admissionID: quietPrepared.admissionID,
          prompt: { text: "start monitor" },
          delivery: "queue",
          mode: "background",
          completion: "parent",
        })
        if (!quietRun.run) throw new Error("Missing quietRun.run")
        yield* firstGate.started.pipe(Effect.timeout("5 seconds"))
        const quietShellID = ShellSchema.ID.create()
        yield* jobs.trackManagedShell({
          id: quietShellID,
          sessionID: quietRun.childSessionID,
          label: "quiet monitor",
          cancel: Effect.void,
        })
        yield* firstGate.release
        yield* sessions.wait(quietRun.childSessionID)
        expect((yield* subagent.wait({ run: quietRun.run, timeout: 0 })).timedOut).toBe(true)
        expect(yield* jobs.pendingHold(quietRun.childSessionID, quietRun.run.generation)).toBeDefined()

        yield* jobs.releaseManagedShell(quietShellID)
        const quietDone = yield* subagent.wait({ run: quietRun.run }).pipe(Effect.timeout("5 seconds"))
        expect(quietDone.receipt.status).toBe("completed")

        // Case 2: plugin delivers synthetic wake then releases tracked shell; child wakes once and reports final answer.
        const wakePrepared = yield* subagent.prepare({ ...input, admissionID: "tracked-wake", target: { kind: "create" } })
        let wakeTurn = 0
        yield* llm.serve(() =>
          wakeTurn++ === 0 ? TestLLM.text("initial", "initial") : TestLLM.text("after monitor wake", "after"),
        )
        const wakeGate1 = yield* llm.gate()
        yield* Effect.addFinalizer(() => wakeGate1.release)
        const wakeRun = yield* subagent.start({
          admissionID: wakePrepared.admissionID,
          prompt: { text: "start monitor 2" },
          delivery: "queue",
          mode: "background",
          completion: "parent",
        })
        if (!wakeRun.run) throw new Error("Missing wakeRun.run")
        yield* wakeGate1.started.pipe(Effect.timeout("5 seconds"))
        const wakeShellID = ShellSchema.ID.create()
        yield* jobs.trackManagedShell({
          id: wakeShellID,
          sessionID: wakeRun.childSessionID,
          label: "wake monitor",
          cancel: Effect.void,
        })
        yield* wakeGate1.release
        yield* sessions.wait(wakeRun.childSessionID)
        expect((yield* subagent.wait({ run: wakeRun.run, timeout: 0 })).timedOut).toBe(true)

        const wakeGate2 = yield* llm.gate()
        yield* Effect.addFinalizer(() => wakeGate2.release)
        yield* sessions.synthetic({
          sessionID: wakeRun.childSessionID,
          text: "Filtered monitor event: ready",
          description: "Monitor event",
        })
        yield* jobs.releaseManagedShell(wakeShellID)
        yield* wakeGate2.started.pipe(Effect.timeout("5 seconds"))
        yield* wakeGate2.release
        const wakeDone = yield* subagent.wait({ run: wakeRun.run }).pipe(Effect.timeout("5 seconds"))
        expect(wakeDone.receipt.status).toBe("completed")
        expect(wakeDone.receipt.output).toContain("after monitor wake")
      }),
    )

    it.live("closes tracked managed shells when experimental.subagent.cancel stops an active or idle child", () =>
      Effect.gen(function* () {
        const { sessions, host, input, parent, llm } = yield* admissionFixture
        const jobs = yield* Job.Service
        const execution = yield* SessionExecution.Service
        const subagent = host.experimental.subagent
        yield* sessions.setPermissions({ sessionID: parent.id, permissions: [{ action: "subagent", resource: "reviewer", effect: "allow" }] })

        // Case 1: active child cancelled mid-turn while holding a tracked managed shell.
        const activePrepared = yield* subagent.prepare({ ...input, admissionID: "cancel-active-managed", target: { kind: "create" } })
        const activeGate = yield* llm.gate()
        yield* Effect.addFinalizer(() => activeGate.release)
        const activeRun = yield* subagent.start({
          admissionID: activePrepared.admissionID,
          prompt: { text: "run active monitor" },
          delivery: "queue",
          mode: "background",
          completion: "parent",
        })
        if (!activeRun.run) throw new Error("Missing activeRun.run")
        yield* activeGate.started.pipe(Effect.timeout("5 seconds"))
        expect(yield* execution.isActive(activeRun.childSessionID)).toBe(true)

        const activeShellID = ShellSchema.ID.create()
        let activeClosed = 0
        yield* jobs.trackManagedShell({
          id: activeShellID,
          sessionID: activeRun.childSessionID,
          label: "active monitor",
          cancel: Effect.sync(() => {
            activeClosed++
          }),
        })
        const cancelledActive = yield* subagent.cancel({ run: activeRun.run })
        expect(cancelledActive.status).toBe("cancelled")
        expect(activeClosed).toBe(1)
        expect((yield* jobs.unacknowledgedBackground).some((item) => item.id === activeShellID)).toBe(false)
        expect((yield* jobs.pendingBackground).some((item) => item.id === activeShellID)).toBe(false)
        yield* activeGate.release
        yield* sessions.wait(activeRun.childSessionID)

        // Case 2: idle held child cancelled while holding a tracked managed shell.
        const idlePrepared = yield* subagent.prepare({ ...input, admissionID: "cancel-idle-managed", target: { kind: "create" } })
        const idleGate = yield* llm.gate()
        yield* Effect.addFinalizer(() => idleGate.release)
        const idleRun = yield* subagent.start({
          admissionID: idlePrepared.admissionID,
          prompt: { text: "run idle monitor" },
          delivery: "queue",
          mode: "background",
          completion: "parent",
        })
        if (!idleRun.run) throw new Error("Missing idleRun.run")
        yield* idleGate.started.pipe(Effect.timeout("5 seconds"))
        const idleShellID = ShellSchema.ID.create()
        let idleClosed = 0
        yield* jobs.trackManagedShell({
          id: idleShellID,
          sessionID: idleRun.childSessionID,
          label: "idle monitor",
          cancel: Effect.sync(() => {
            idleClosed++
          }),
        })
        yield* idleGate.release
        yield* sessions.wait(idleRun.childSessionID)
        expect((yield* subagent.wait({ run: idleRun.run, timeout: 0 })).timedOut).toBe(true)

        const cancelledIdle = yield* subagent.cancel({ run: idleRun.run })
        expect(cancelledIdle.status).toBe("cancelled")
        expect(idleClosed).toBe(1)
        expect((yield* jobs.unacknowledgedBackground).some((item) => item.id === idleShellID)).toBe(false)
        expect((yield* jobs.pendingBackground).some((item) => item.id === idleShellID)).toBe(false)
      }),
    )
  })

})
