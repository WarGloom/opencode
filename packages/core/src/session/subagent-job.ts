export * as SubagentJob from "./subagent-job.js"

import { Cause, Clock, Context, Deferred, Duration, Effect, Exit, Layer, Option, Scope } from "effect"
import { Node } from "@opencode/util/effect/app-node"
import type { LayerNode } from "@opencode/util/effect/layer-node"
import { CodeModeAgents } from "../codemode/agents.js"
import { Job } from "../job.js"
import { Bus } from "../bus.js"
import { Database } from "../database/database.js"
import { Config } from "../config.js"
import { Instance } from "../instance/service.js"
import { Session } from "../session.js"
import { SessionExecution } from "./execution.js"
import { SessionStopTree } from "./stop-tree.js"
import type { SessionSchema } from "./schema.js"
import { SessionStore } from "./store.js"
import { SubagentCompletion } from "./subagent-completion.js"
import { SubagentAdmissionStore } from "./subagent-admission-store.js"
import { SubagentSteerBinding } from "./subagent-steer-binding.js"
import { SessionMessage } from "./message.js"
import { SessionEvent } from "./event.js"
import { SessionInbox } from "./inbox.js"
import { SessionBackground } from "./background.js"
import { Event } from "@opencode/schema/event"

type Recovery = Extract<Job.Recovery, { kind: "subagent" }>
type StopTree = (sessionID: SessionSchema.ID) => Effect.Effect<void>
type HeldHandoff = { readonly cancel: SessionInbox.Interface["cancelLocked"] }
type Admitted = { readonly sessionID: Session.ID; readonly ids: Set<SessionMessage.ID> }
type Outcome = Pick<Job.Info, "id" | "generation" | "status" | "output" | "error">

const hasText = (assistant: SessionMessage.Assistant) =>
  assistant.content.some((part) => part.type === "text" && part.text.length > 0)

// The sender reads a closed generation's outcome, so what was not delivered goes where its result or error text goes.
const annotate = <T extends Outcome>(info: T, note: string): T =>
  info.status === "completed"
    ? { ...info, output: `${info.output ?? SubagentCompletion.NO_TEXT}\n\n${note}` }
    : {
        ...info,
        error: `${info.error ?? (info.status === "error" ? "Subagent failed" : "Subagent cancelled")}\n\n${note}`,
      }

export interface Interface {
  /** `promptID` names the child prompt admitted for the started or joined generation; closing the generation cancels it if unread. */
  readonly start: (recovery: Recovery, promptID?: SessionMessage.ID, handoff?: HeldHandoff) => Effect.Effect<Job.Info>
  /** Cancels the admitted prompts a closed generation never read and appends what was not delivered to its outcome. */
  readonly settle: <T extends Outcome>(info: T) => Effect.Effect<T>
  background: (recovery: Recovery) => Effect.Effect<void>
  notify: (recovery: Recovery, startedAt: number) => Effect.Effect<void>
  current: (childSessionID: Session.ID, mode?: "handoff") => Effect.Effect<Job.Info | undefined>
  /** Settles the child's running rows that no Job or admission owns any more; see `settleOrphans`. */
  readonly settleOrphans: (childSessionID: string) => Effect.Effect<void>
  readonly join: (
    recovery: Recovery,
    promptID: SessionMessage.ID,
    publish: Effect.Effect<void, unknown>,
  ) => Effect.Effect<boolean, unknown>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/SubagentJob") {}

const interruptOnCancel =
  (jobs: Job.Interface, execution: SessionExecution.Interface, id: SessionSchema.ID) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    effect.pipe(
      Effect.onInterrupt(() =>
        jobs.isCancelled(id).pipe(Effect.flatMap((cancelled) => (cancelled ? execution.interrupt(id) : Effect.void))),
      ),
    )

// Cancelling an idle held subagent stops its tree and settles the cancelled report (caller cancels only;
// quiet and teardown cancels leave no report). An active run is cancelled through its interruption path.
const cancelHook = (
  jobs: Job.Interface,
  execution: SessionExecution.Interface,
  id: SessionSchema.ID,
  stopTree?: StopTree,
  cancelManaged?: (sessionID: SessionSchema.ID) => Effect.Effect<void>,
) =>
  Effect.gen(function* () {
    yield* cancelManaged ? cancelManaged(id) : jobs.cancelManagedShells(id)
    if (yield* execution.isActive(id)) return
    // Only the real coordinator knows held idle subagents; a lightweight test double without the hook
    // leaves active cancellation to the run's interrupt handler.
    if (!execution.cancelIdleSubagent) return
    const info = yield* jobs.get(id)
    const quiet = info?.quiet === true
    const caller = !quiet && (yield* jobs.isCancelled(id))
    const stopping = CodeModeAgents.isStopping(id)
    const stop = stopping
      ? Effect.void
      : stopTree
        ? stopTree(id)
        : jobs.cancelSession(id, { quiet: true }).pipe(Effect.asVoid)
    yield* execution.cancelIdleSubagent(id, stop, { report: caller })
  })

const jobSpec = (
  jobs: Job.Interface,
  execution: SessionExecution.Interface,
  recovery: Recovery,
  options?: {
    readonly notificationID?: Job.Background["notificationID"]
    readonly stopTree?: StopTree
  },
) => {
  const id = recovery.childSessionID
  return {
    id,
    type: "subagent" as const,
    title: recovery.description,
    recovery,
    ...(options?.notificationID === undefined ? {} : { notificationID: options.notificationID }),
    background: true as const,
    cancel: cancelHook(jobs, execution, id, options?.stopTree),
  }
}

export function start(
  jobs: Job.Interface,
  execution: SessionExecution.Interface,
  recovery: Recovery,
  options?: {
    readonly notificationID?: Job.Background["notificationID"]
    /** Restart recovery continues the child's interrupted turn. */
    readonly continued?: boolean
    readonly stopTree?: StopTree
  },
) {
  const id = recovery.childSessionID
  return jobs.start({
    ...jobSpec(jobs, execution, recovery, options),
    run: interruptOnCancel(
      jobs,
      execution,
      id,
    )(
      Effect.gen(function* () {
        yield* execution.resume(id, { continued: options?.continued })
        // Held work keeps the job running across idle turns until its report is acknowledged or it is cancelled.
        yield* jobs.awaitHeld(id)
        return ""
      }),
    ),
  })
}

/**
 * Settles running plugin rows whose generation can no longer end by itself: this process runs no Job for it, and no
 * accepted or running admission lets its plugin start it again. The parent gets no report. A completion group only
 * stops waiting for the member, which wakes the parent when its other members already reported.
 */
export const settleOrphans = Effect.fnUntraced(function* (
  deps: {
    readonly jobs: Job.Interface
    readonly admissions: Pick<SubagentAdmissionStore.Service["Service"], "forChild">
    readonly poke: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  },
  childSessionID?: string,
) {
  const settled: Recovery[] = []
  for (const { id, notificationID, status, recovery } of yield* deps.jobs.pendingBackground) {
    if (status !== "running" || recovery.kind !== "subagent" || recovery.pluginID === undefined) continue
    if (childSessionID !== undefined && recovery.childSessionID !== childSessionID) continue
    const entries = yield* deps.admissions.forChild(recovery.childSessionID, recovery.generation)
    if (
      entries.some(
        (entry) =>
          entry.pluginID === recovery.pluginID && (entry.status === "accepted" || entry.status === "running"),
      )
    )
      continue
    const live = yield* deps.jobs.get(id)
    if (live?.status === "running" && live.notificationID === notificationID) continue
    const parentID = recovery.parentSessionID
    const member = yield* deps.jobs.completionMember(parentID, recovery.childSessionID, notificationID)
    const wake = member !== undefined && (yield* deps.jobs.finishCompletionMember(parentID, member, false))
    yield* deps.jobs.completeBackground(notificationID)
    if (wake) yield* deps.poke(parentID)
    settled.push(recovery)
  }
  return settled
})

/** Restores an unclaimed running subagent row after restart as a held job with its existing notification id. */
export function rehydrate(
  jobs: Job.Interface,
  execution: SessionExecution.Interface,
  recovery: Recovery,
  options: {
    readonly notificationID: Job.Background["notificationID"]
    readonly stopTree?: StopTree
  },
) {
  const id = recovery.childSessionID
  return jobs.rehydrate({
    ...jobSpec(jobs, execution, recovery, options),
    notificationID: options.notificationID,
    held: true,
    run: interruptOnCancel(
      jobs,
      execution,
      id,
    )(jobs.awaitHeld(id).pipe(Effect.as(""))),
  })
}

const make = Effect.gen(function* () {
  const sessions = yield* Session.Service
  const jobs = yield* Job.Service
  const { stopTree } = SessionStopTree.make(sessions, jobs)
  const cancelManagedTree = (sessionID: SessionSchema.ID, seen = new Set<SessionSchema.ID>()): Effect.Effect<void> =>
    Effect.gen(function* () {
      if (seen.has(sessionID)) return
      seen.add(sessionID)
      yield* jobs.cancelManagedShells(sessionID)
      const children = yield* sessions
        .list({ parentID: sessionID, limit: 1000 })
        .pipe(Effect.orElseSucceed(() => ({ data: [] })))
      yield* Effect.forEach(children.data, (child) => cancelManagedTree(child.id, seen), { discard: true })
    })
  const admissions = yield* SubagentAdmissionStore.Service
  const execution = yield* SessionExecution.Service
  const instances = yield* Instance.Service
  const store = yield* SessionStore.Service
  const { db } = yield* Database.Service
  const bus = yield* Bus.Service
  const scope = yield* Scope.Scope
  // Jobs and their completion observers outlive the plugin that launched them.
  // Fork with the global context too, rather than retaining the caller's location.
  const context = yield* Effect.context<never>()
  // Child prompts admitted for a running generation, by generation. Closing the generation cancels the unread ones.
  const admitted = new Map<string, Admitted>()
  // Generations whose prompts are closed, with the note on what was left undelivered, until their observer is done.
  const closing = new Map<string, Deferred.Deferred<string | undefined>>()
  // Native generations that already have an observer in this process, whether they started here or joined a job resumed at restart.
  const watched = new Set<string>()
  // One observer per job generation, including continuations of the same child.
  const notifications = new Set<string>()
  const ending = new Set<string>()
  const revisions = new Map<string, number>()
  const leadEpisodes = new Map<Session.ID, { readonly since: number }>()
  const sleepUntil = Effect.fnUntraced(function* (since: number, minutes: number) {
    const now = yield* Clock.currentTimeMillis
    yield* Effect.sleep(Duration.millis(Math.max(0, since + minutes * 60_000 - now)))
  })
  const noticeWhileHeld = Effect.fnUntraced(function* (held: {
    readonly child: Session.Info
    readonly parentID: Session.ID
    readonly assistantID: SessionMessage.ID | undefined
    readonly since: number
    readonly started: Deferred.Deferred<void>
    readonly scope: Scope.Scope
  }) {
    const childID = held.child.id
    const ownRunning = jobs.backgroundJobs.pipe(
      Effect.map((items) =>
        items.filter(
          (item) =>
            item.sessionID === childID &&
            item.status === "running" &&
            (item.kind === "shell" || item.kind === "codemode"),
        ),
      ),
      // An outbox row left by a previous server is not a live job until it is reattached.
      Effect.flatMap((items) =>
        Effect.filter(items, (item) => jobs.get(item.id).pipe(Effect.map((info) => info?.status === "running"))),
      ),
    )
    const running = yield* ownRunning
    if (running.length === 0) return
    const experimental = yield* Config.Service.use((config) => config.entries()).pipe(
      instances.provide(held.child),
      Effect.map((entries) => Config.latest(entries, "experimental")),
    )
    const reminder = experimental?.subagent_job_reminder_minutes ?? 7
    const leadNote = experimental?.subagent_job_lead_note_minutes ?? 20
    const waitForJobs = (items: typeof running) =>
      Effect.forEach(items, (job) => jobs.wait({ id: job.id }), { concurrency: "unbounded", discard: true })

    if (leadNote !== 0 && !leadEpisodes.has(childID)) {
      const episode = { since: held.since }
      const noJobs = Effect.gen(function* () {
        let current = running
        while (current.length > 0) {
          yield* waitForJobs(current)
          current = yield* ownRunning
        }
      })
      const notifyLead = Effect.gen(function* () {
        yield* sleepUntil(episode.since, leadNote)
        const current = yield* ownRunning
        if (current.length === 0) return
        const now = yield* Clock.currentTimeMillis
        const minutes = Math.floor((now - episode.since) / 60_000)
        const labels = current.map((job) => `${job.id} (${JSON.stringify(job.title ?? job.kind)})`).join(", ")
        yield* sessions.synthetic({
          id: SessionMessage.ID.make(`msg_subagent_job_lead_note_${childID}_${episode.since}`),
          sessionID: held.parentID,
          description: "Subagent still waiting on jobs",
          text: `Subagent ${childID} is still waiting on jobs ${labels} after ${minutes} minutes.`,
          metadata: { notice: "subagent-job-lead-note", childID, jobIDs: current.map((job) => job.id) },
        })
      })
      // Keep the episode until the last own job ends, even after the lead note or another child turn.
      yield* Effect.sync(() => leadEpisodes.set(childID, episode)).pipe(
        Effect.andThen(
          Effect.raceFirst(
            noJobs,
            notifyLead.pipe(
              Effect.ignoreCause({ log: "Warn", message: "Failed to send held subagent job lead note" }),
              Effect.andThen(Effect.never),
            ),
          ).pipe(
            Effect.ensuring(Effect.sync(() => leadEpisodes.delete(childID))),
            Effect.interruptible,
            Effect.forkIn(held.scope, { startImmediately: true }),
          ),
        ),
        Effect.uninterruptible,
      )
    }

    const assistantID = held.assistantID
    if (reminder === 0 || assistantID === undefined) return
    const remindChild = Effect.gen(function* () {
      yield* sleepUntil(held.since, reminder)
      const current = yield* ownRunning
      if (current.length === 0 || (yield* execution.isActive(childID))) return
      const elapsed = yield* Clock.currentTimeMillis
      yield* sessions.synthetic({
        id: SessionMessage.ID.make(`msg_subagent_job_reminder_${assistantID}`),
        sessionID: childID,
        description: "Background job reminder",
        text: [
          "Your background jobs are still running:",
          ...current.map(
            (job) =>
              `- ${job.id} (${job.kind}, ${Math.floor(Math.max(0, elapsed - job.time.started) / 1_000)}s): ${JSON.stringify(job.title ?? job.kind)}`,
          ),
          "Check whether each job is still making progress. Stop any hung job. If the jobs are legitimately busy, end your turn and let them continue.",
        ].join("\n"),
        metadata: { notice: "subagent-job-reminder", childID, jobIDs: current.map((job) => job.id) },
      })
    })
    yield* Effect.raceAllFirst([Deferred.await(held.started), waitForJobs(running), remindChild])
  })
  const restorePrompts = Effect.fnUntraced(function* (
    recovery: Pick<Recovery, "pluginID" | "generation" | "parentSessionID" | "childSessionID">,
  ) {
    if (recovery.pluginID === undefined || recovery.generation === undefined || closing.has(recovery.generation)) return
    const pending = yield* SessionInbox.list(db, recovery.childSessionID)
    for (const item of pending) {
      if (item.type !== "user") continue
      const binding = SubagentSteerBinding.decode(item.payload.metadata?.opencodeSubagentSteer)
      if (
        Option.isNone(binding) ||
        binding.value.pluginID !== recovery.pluginID ||
        binding.value.parentSessionID !== recovery.parentSessionID ||
        binding.value.generation !== recovery.generation ||
        item.id !== SubagentSteerBinding.promptID(binding.value)
      )
        continue
      const owner = yield* admissions.get(recovery.pluginID, binding.value.admissionID)
      if (
        owner?.childSessionID !== recovery.childSessionID ||
        owner.generation !== recovery.generation ||
        owner.parentSessionID !== recovery.parentSessionID
      )
        continue
      const entry = admitted.get(recovery.generation)
      if (entry) entry.ids.add(item.id)
      else admitted.set(recovery.generation, { sessionID: recovery.childSessionID, ids: new Set([item.id]) })
      yield* execution.bindPrompt?.(recovery.generation, item.id) ?? Effect.void
    }
  })
  const current = Effect.fn(function* (childSessionID: Session.ID, mode?: "handoff") {
    const info = yield* jobs.get(childSessionID)
    if (info === undefined) return undefined
    if (info.status !== "running") {
      ending.delete(info.generation)
      return undefined
    }
    if (!ending.has(info.generation)) return info
    // The native loop can finish before its held report. A plugin handoff must not wait for the hold to clear.
    if (mode === "handoff" && (yield* jobs.pendingHold(childSessionID, info.generation)) &&
      (yield* admissions.forChild(childSessionID, info.generation)).length === 0) return info
    yield* jobs.wait({ id: childSessionID, generation: info.generation })
    return undefined
  })

  const unread = (entry: Admitted) =>
    sessions.inbox(entry.sessionID).pipe(
      Effect.catchTag("Session.NotFoundError", () => Effect.succeed([])),
      Effect.map((items) => items.flatMap((item) => (item.type === "user" && entry.ids.has(item.id) ? [item] : []))),
    )

  // Cancels the entry's unread prompts and words what was left undelivered.
  const cancelUnread = (entry: Admitted, handoff?: HeldHandoff): Effect.Effect<string | undefined> =>
    unread(entry).pipe(
      Effect.flatMap((items) =>
        Effect.forEach(items, (item) => {
          const cancelled = [{ id: item.id, text: item.payload.text }]
          return handoff
            ? handoff.cancel({ sessionID: entry.sessionID, id: item.id }).pipe(
                Effect.as(cancelled), Effect.catchTag("SessionInbox.LifecycleConflict", () => Effect.succeed([])),
              )
            : sessions.cancelInbox({ sessionID: entry.sessionID, inboxID: item.id }).pipe(
                Effect.as(cancelled),
                // The child consumed it meanwhile, or the session is gone: nothing is left to cancel.
                Effect.catchTag(["Session.InboxConflictError", "Session.NotFoundError"], () => Effect.succeed([])),
              )
        }),
      ),
      Effect.map((cancelled) => {
        const prompts = cancelled.flat()
        return prompts.length === 0 ? undefined : SubagentCompletion.undelivered(prompts)
      }),
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterrupts(cause),
        (cause) =>
          Effect.logError("Failed to cancel unread subagent prompts", { sessionID: entry.sessionID, cause }).pipe(
            Effect.as(undefined),
          ),
      ),
    )

  // The first caller closes a generation's admitted prompts and shares its note with later callers. The claim is
  // taken before the cancel runs, so an interrupted caller must not abandon it: the cancel runs to completion.
  const close = (generation: string, handoff?: HeldHandoff): Effect.Effect<string | undefined> =>
    Effect.uninterruptibleMask((restore) =>
      Effect.suspend(() => {
        const closed = closing.get(generation)
        if (closed !== undefined) return restore(Deferred.await(closed))
        const entry = admitted.get(generation)
        if (entry === undefined) return Effect.succeed(undefined)
        admitted.delete(generation)
        const done = Deferred.makeUnsafe<string | undefined>()
        const release = execution.releaseGeneration?.(generation) ?? Effect.void
        closing.set(generation, done)
        // Whatever the cancel's exit, the waiters get an answer: an interrupt cause never reaches them.
        return release.pipe(
          Effect.andThen(cancelUnread(entry, handoff)),
          Effect.onExit((exit) => Deferred.succeed(done, Exit.isSuccess(exit) ? exit.value : undefined)),
        )
      }),
    )

  // Registers a prompt for its generation. A generation that closed without the admissions lock (a cancel) never saw
  // it, so the prompt is cancelled and reported at once, the way the generation's observer would have.
  const register = Effect.fnUntraced(function* (
    recovery: Recovery, info: Job.Info, prompt: { id: SessionMessage.ID; handoff?: HeldHandoff },
  ) {
    const promptID = prompt.id
    const entry = admitted.get(info.generation)
    if (entry === undefined)
      admitted.set(info.generation, { sessionID: recovery.childSessionID, ids: new Set([promptID]) })
    else entry.ids.add(promptID)
    const live = yield* jobs.get(recovery.childSessionID)
    if (!closing.has(info.generation) && live?.generation === info.generation && live.status === "running") {
      yield* execution.bindPrompt?.(info.generation, promptID) ?? Effect.void
      return
    }
    if (prompt.handoff) {
      yield* close(info.generation, prompt.handoff)
      if (live?.generation !== info.generation || live.quiet) closing.delete(info.generation)
      return
    }
    const registered = admitted.get(info.generation)
    registered?.ids.delete(promptID)
    if (registered?.ids.size === 0) admitted.delete(info.generation)
    const note = yield* cancelUnread({ sessionID: recovery.childSessionID, ids: new Set([promptID]) })
    if (note === undefined) return
    const status = live?.generation === info.generation && live.status !== "running" ? live.status : "cancelled"
    // The start that registered this prompt must not fail over its report: a parent deleted meanwhile has nobody to tell.
    yield* SubagentCompletion.deliver(sessions, jobs, { status, output: note, error: note, recovery }).pipe(
      Effect.ignoreCause({ log: "Error", message: "Failed to report an unread subagent prompt" }),
    )
  })

  const settle = <T extends Outcome>(info: T): Effect.Effect<T> =>
    info.status === "running"
      ? Effect.succeed(info)
      : Effect.gen(function* () {
          const owners = yield* admissions.forChild(info.id, info.generation)
          yield* Effect.forEach(owners, restorePrompts, { discard: true })
          const note = yield* close(info.generation)
          return note === undefined ? info : annotate(info, note)
        })

  // A native generation reports its outcome from the child's settlement, so the undelivered prompts follow as their own report.
  const reportUndelivered = Effect.fnUntraced(function* (recovery: Recovery, info: Job.Info) {
    const note = yield* close(info.generation)
    closing.delete(info.generation)
    if (note !== undefined)
      yield* SubagentCompletion.deliver(sessions, jobs, { status: info.status, output: note, error: note, recovery })
  })

  const notify = Effect.fn("SubagentJob.notify")(function* (recovery: Recovery, startedAt: number) {
    const key = `${recovery.childSessionID}:${recovery.generation ?? startedAt}`
    if (notifications.has(key)) return
    notifications.add(key)
    yield* Effect.gen(function* () {
      const waited = (yield* jobs.wait({ id: recovery.childSessionID, generation: recovery.generation })).info
      const info = waited && (yield* settle(waited))
      if (info) {
        ending.delete(info.generation)
        // The owning plugin's cancel marks its admissions before it stops the job. That caller already has the
        // outcome, so it is recorded on the Job and admission without a parent completion wake.
        let ownerCancelled = false
        let unreportedAnswers: string | undefined
        if (recovery.pluginID !== undefined)
          yield* admissions.serialized(
            Effect.gen(function* () {
              const entries = yield* admissions.forChild(recovery.childSessionID, info.generation)
              for (const entry of entries) {
                if (entry.pluginID !== recovery.pluginID) continue
                if (entry.ownerCancelled === true && info.status === "cancelled") ownerCancelled = true
                unreportedAnswers ??= entry.unreportedAnswers
                yield* admissions.put({ ...entry, status: info.status, output: info.output, error: info.error })
              }
            }),
          )
        const member = info.notificationID
          ? yield* jobs.completionMember(recovery.parentSessionID, recovery.childSessionID, info.notificationID)
          : undefined
        if (!ownerCancelled || member) {
          const outstanding =
            member && info.status === "completed"
              ? yield* SessionBackground.outstanding(jobs, store, recovery.childSessionID, yield* execution.active)
              : []
          const result = {
            ...info,
            unreportedAnswers,
            recovery: member ? { ...recovery, completionMember: member, outstanding } : recovery,
          }
          if (member && info.notificationID) yield* jobs.updateCompletionSnapshot(info.notificationID, result.recovery)
          yield* SubagentCompletion.deliver(sessions, jobs, result)
        }
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          notifications.delete(key)
          if (recovery.generation !== undefined) closing.delete(recovery.generation)
        }),
      ),
      // The global context drops the caller's span annotations; delivery is the parent session's work.
      Effect.annotateSpans("session.id", recovery.parentSessionID),
      Effect.forkIn(scope, { startImmediately: true }),
      Effect.setContext(context),
    )
  })

  const startGeneration = Effect.fn(function* (
    recovery: Recovery,
    promptID?: SessionMessage.ID,
    existing?: Job.Info | HeldHandoff,
  ) {
    yield* restorePrompts(recovery)
    const handoff = existing && "cancel" in existing ? existing : undefined
    const currentJob = existing === undefined
      ? (recovery.pluginID === undefined ? undefined : yield* current(recovery.childSessionID))
      : "generation" in existing ? existing : undefined
    const generation = recovery.generation ?? crypto.randomUUID()
    const captureUnreportedAnswers = Effect.gen(function* () {
      if (recovery.pluginID === undefined || recovery.completion !== "parent") return
      const afterSeq = yield* jobs.subagentAfterSeq(recovery.childSessionID)
      if (afterSeq === undefined) return
      const entries = (yield* admissions.forChild(recovery.childSessionID, generation)).filter(
        (entry) => entry.pluginID === recovery.pluginID,
      )
      if (!entries.some((entry) => entry.admissionID === recovery.admissionID && entry.start?.mode === "background"))
        return
      const result = yield* store.turnFinalAssistantsAfter({ sessionID: recovery.childSessionID, afterSeq })
        .pipe(Effect.result)
      if (result._tag === "Failure") return
      const unreportedAnswers = SubagentCompletion.texts(result.success, "")
      if (!unreportedAnswers) return
      for (const entry of entries) yield* admissions.put({ ...entry, unreportedAnswers })
      // The admission now owns these answers. Retire the cursor before a successor can use it.
      const current = yield* jobs.currentGeneration(recovery.childSessionID, generation)
      if (current) yield* jobs.retireSubagentCursor(recovery.childSessionID, current.generation)
    })
    // A native follow-up during settlement needs a new job, but its wake must still be cancellable.
    // A forced resume after the old execution releases would revive work a stop already silenced.
    const settling = recovery.pluginID === undefined && promptID !== undefined && currentJob !== undefined &&
      (yield* jobs.currentGeneration(recovery.childSessionID, currentJob.generation))?.running === false
    if (currentJob !== undefined)
      revisions.set(currentJob.generation, (revisions.get(currentJob.generation) ?? 0) + 1)
    // A durable join cursor plus an unclaimed successful idle means there is a report to
    // finish, not an interrupted model step to resume.
    const restoreHeld =
      recovery.pluginID !== undefined &&
      recovery.afterSeq !== undefined &&
      currentJob === undefined &&
      execution.restoreHeldSubagent !== undefined &&
      execution.recheckSubagent !== undefined &&
      (yield* store.get(recovery.childSessionID))?.outcome === "succeeded" &&
      !(yield* store.listSuspended()).includes(recovery.childSessionID)
    return yield* jobs
      .start({
        id: recovery.childSessionID,
        type: "subagent",
        title: recovery.description,
        metadata: {},
        recovery,
        background: recovery.pluginID === undefined,
        held: restoreHeld,
        generation,
        notificationID:
          recovery.generation === undefined ? undefined : SessionMessage.ID.make(`msg_subagent_${recovery.generation}`),
        durable: recovery.pluginID !== undefined,
        cancel: cancelHook(jobs, execution, recovery.childSessionID, stopTree, cancelManagedTree),
        accept:
          recovery.pluginID === undefined
            ? undefined
            : (info) =>
                bus
                  .publish(
                    SessionEvent.ChildAccepted,
                    {
                      sessionID: recovery.parentSessionID,
                      childSessionID: recovery.childSessionID,
                      generation: info.generation,
                    },
                    { id: Event.ID.make(`evt_subagent_accepted_${info.generation}`) },
                  )
                  .pipe(Effect.asVoid),
        run: Effect.gen(function* () {
          const noticeScope = yield* Effect.scope
          const startedSeq =
            (yield* execution.periodStartSeq(recovery.childSessionID)) ??
            (yield* Bus.latestSequence(db, recovery.childSessionID))
          const revision = revisions.get(generation) ?? 0
          const abandoned = yield* execution.recovery(recovery.childSessionID, generation).pipe(Effect.result)
          if (recovery.pluginID !== undefined && abandoned._tag === "Failure")
            return yield* Effect.fail(abandoned.failure)
          const resumed =
            abandoned._tag === "Failure"
              ? Exit.fail(abandoned.failure)
              : settling || restoreHeld ? Exit.void : yield* sessions.resume(recovery.childSessionID).pipe(Effect.exit)
          // The idle that closed a failed resume. A coordinator can start the next run before the resume returns.
          const failedIdle = Exit.isFailure(resumed)
            ? (yield* sessions.messages({ sessionID: recovery.childSessionID, order: "desc", limit: 20 })).find(
                (message) => message.type === "idle",
              )?.id
            : undefined
          let recovered = abandoned._tag === "Success" && abandoned.success === "committed"
          // Prompts already woken once for a finished run: a second unread outcome is final, not another wake.
          const rewoken = new Set<SessionMessage.ID>()
          while (true) {
            const started = yield* Deferred.make<void>()
            const unsubscribe = yield* bus.listen((event) =>
              event.type === SessionEvent.Execution.Started.type &&
              event.durable?.aggregateID === recovery.childSessionID
                ? Deferred.succeed(started, undefined).pipe(Effect.asVoid)
                : Effect.void,
            )
            const result = yield* Effect.gen(function* () {
              yield* sessions.wait(recovery.childSessionID)
              const since = yield* Clock.currentTimeMillis
              const recoveryResult = yield* execution.recovery(recovery.childSessionID, generation).pipe(Effect.result)
              recovered = (recoveryResult._tag === "Success" && recoveryResult.success === "committed") || recovered
              const result = yield* admissions.serialized(
                Effect.gen(function* () {
                  const info = yield* jobs.get(recovery.childSessionID)
                  if (info?.generation !== generation) return Exit.succeed("")
                  if (yield* execution.isActive(recovery.childSessionID)) return undefined
                  yield* restorePrompts(recovery)
                  const messages = yield* sessions.messages({
                    sessionID: recovery.childSessionID,
                    order: "desc",
                    limit: 20,
                  })
                  const assistant = messages.find((message) => message.type === "assistant")
                  if (recovery.pluginID !== undefined && recoveryResult._tag === "Failure") {
                    yield* captureUnreportedAnswers
                    return Exit.fail(recoveryResult.failure)
                  }
                  if (recoveryResult._tag === "Failure") {
                    const child = yield* sessions.get(recovery.childSessionID)
                    if (child.outcome === "failed") return Exit.fail(assistant?.error ?? recoveryResult.failure)
                    if (child.outcome !== "succeeded") return "await-start" as const
                    recovered = true
                  }
                  const child = yield* sessions.get(recovery.childSessionID)
                  const failedAt = messages.findIndex((message) => message.id === failedIdle)
                  // A run that answered after the failed resume, such as a model fallback's continuation, decides the outcome.
                  const answered =
                    failedIdle !== undefined &&
                    assistant !== undefined &&
                    (failedAt === -1 || messages.indexOf(assistant) < failedAt)
                  const resumeFailed =
                    !recovered &&
                    !answered &&
                    Exit.isFailure(resumed) &&
                    (revisions.get(generation) ?? 0) === revision
                  // A plugin generation is still open, so a prompt admitted for it that the finished run left unread had
                  // its wake lost: start the next run for it. A native generation already reported at the child's
                  // settlement, so a later run's answer would reach nobody; its unread prompts are cancelled when it closes.
                  const entry = recovery.pluginID === undefined ? undefined : admitted.get(generation)
                  if (
                    entry !== undefined &&
                    !resumeFailed &&
                    child.outcome !== "failed" &&
                    child.outcome !== "interrupted"
                  ) {
                    const stranded = (yield* unread(entry)).filter((item) => !rewoken.has(item.id))
                    if (stranded.length > 0) {
                      stranded.forEach((item) => {
                        rewoken.add(item.id)
                      })
                      // Every execution publishes Started before its first drain, so this resolves even if the row is cancelled meanwhile.
                      yield* execution.wake(recovery.childSessionID)
                      return "await-start" as const
                    }
                  }
                  if (recovery.pluginID !== undefined && !resumeFailed && child.outcome === "succeeded") {
                    const outstanding = (yield* jobs.pendingBackground).some(
                      ({ recovery: work }) =>
                        (work.kind === "shell" || work.kind === "codemode") && work.sessionID === child.id,
                    )
                    // Keep the generation open until the job notifier wakes the child. Include finished jobs
                    // whose notice is not yet admitted; the notifier consumes the row only after waking.
                    if (outstanding)
                      return {
                        held: child,
                        assistantID: assistant?.id,
                        hold: yield* jobs.pendingHold(child.id, generation),
                      }
                    const hold = yield* jobs.pendingHold(child.id, generation)
                    if (hold) return { hold }
                    if ((yield* execution.isActive(child.id)) || (yield* Deferred.isDone(started))) return undefined
                  }
                  ending.add(generation)
                  if (resumeFailed || child.outcome === "failed" || child.outcome === "interrupted")
                    yield* captureUnreportedAnswers
                  if (resumeFailed) return Exit.failCause(resumed.cause)
                  if (child.outcome === "failed" || child.outcome === "interrupted")
                    return Exit.fail(assistant?.error ?? new Error(`Subagent execution ${child.outcome}`))
                  if (recovery.pluginID !== undefined) {
                    const afterSeq = yield* jobs.subagentAfterSeq(recovery.childSessionID)
                    const joined = afterSeq === undefined
                      ? undefined
                      : yield* store.turnFinalAssistantsAfter({ sessionID: child.id, afterSeq }).pipe(Effect.result)
                    if (joined?._tag === "Failure") return Exit.fail(joined.failure)
                    const observed = joined ? joined.success.findLast(hasText) : yield* store
                      .lastAssistantAfter({ sessionID: recovery.childSessionID, afterSeq: startedSeq })
                      .pipe(
                        Effect.catchCauseIf(
                          (cause) => !Cause.hasInterrupts(cause),
                          (cause) =>
                            Effect.logWarning("subagent output model observation failed", {
                              sessionID: recovery.childSessionID,
                              cause,
                            }).pipe(Effect.as(undefined)),
                        ),
                      )
                    if (
                      observed !== undefined &&
                      (joined !== undefined || (observed.id === assistant?.id && hasText(observed)))
                    ) {
                      const entries = yield* admissions.forChild(recovery.childSessionID, generation)
                      for (const entry of entries) {
                        if (entry.pluginID === recovery.pluginID)
                          yield* admissions.put({ ...entry, outputModel: observed.model })
                      }
                    }
                    return Exit.succeed(joined ? SubagentCompletion.texts(joined.success) : SubagentCompletion.texts(assistant ? [assistant] : []))
                  }
                  return Exit.succeed("")
                }),
              )
              if (result === "await-start") {
                yield* Deferred.await(started)
                return undefined
              }
              if (result && "held" in result && result.held !== undefined) {
                yield* noticeWhileHeld({
                  child: result.held,
                  parentID: recovery.parentSessionID,
                  assistantID: result.assistantID,
                  since,
                  started,
                  scope: noticeScope,
                }).pipe(Effect.ignoreCause({ log: "Warn", message: "Failed to send held subagent job notices" }))
                yield* result.hold !== undefined
                  ? Effect.raceFirst(result.hold, Deferred.await(started))
                  : Deferred.await(started)
                return undefined
              }
              if (result && "hold" in result) {
                // Stay open to follow-ups while a descendant blocks completion. Re-read the outcome
                // after the next drain or a release without a new drain (for example, inbox cancellation).
                if (result.hold !== undefined) yield* Effect.raceFirst(result.hold, Deferred.await(started))
                return undefined
              }
              return result
            }).pipe(Effect.ensuring(unsubscribe))
            if (result === undefined) continue
            if (Exit.isFailure(result)) return yield* Effect.failCause(result.cause)
            return result.value
          }
        }).pipe(
          Effect.scoped,
          Effect.onInterrupt(() =>
            jobs
              .isCancelled(recovery.childSessionID)
              .pipe(
                Effect.flatMap((cancelled) => (cancelled ? execution.interrupt(recovery.childSessionID) : Effect.void)),
              ),
          ),
          Effect.onExit(() =>
            Effect.gen(function* () {
              const info = yield* jobs.get(recovery.childSessionID)
              if (info?.generation === generation) ending.add(generation)
            }),
          ),
        ),
      })
      .pipe(
        Effect.tap((info) => (promptID === undefined ? Effect.void : register(recovery, info, {
          id: promptID, handoff,
        }))),
        Effect.tap((info) =>
          recovery.pluginID === undefined ? Effect.void : execution.bindJob(recovery.childSessionID, info.generation),
        ),
        Effect.tap(() =>
          Effect.gen(function* () {
            const id = recovery.childSessionID
            if (!restoreHeld) {
              if (recovery.pluginID !== undefined || settling) yield* execution.wake(id)
              return
            }
            yield* execution.restoreHeldSubagent?.(id, recovery.afterSeq) ?? Effect.void
            const pending = yield* SessionInbox.boundary(db, id, "input")
            if (SessionInbox.drainable(pending)) yield* execution.wake(id)
            else yield* execution.recheckSubagent?.(id) ?? Effect.void
          }),
        ),
        Effect.tap((info) => {
          // A plugin generation reports through notify. A native one reports at the child's settlement, so its
          // first start in this process also forks the observer that closes it. A plugin start claims its generation
          // too, so a native follow-up that joins it leaves the closing to notify.
          const closes = recovery.pluginID === undefined && !watched.has(info.generation)
          watched.add(info.generation)
          return jobs.wait({ id: info.id, generation: info.generation }).pipe(
            Effect.tap((waited) =>
              closes && waited.info !== undefined ? reportUndelivered(recovery, waited.info) : Effect.void,
            ),
            Effect.tap(() =>
              (execution.releaseGeneration?.(info.generation) ?? Effect.void).pipe(
                Effect.andThen(
                  Effect.sync(() => {
                    ending.delete(info.generation)
                    revisions.delete(info.generation)
                    watched.delete(info.generation)
                  }),
                ),
              ),
            ),
            Effect.forkIn(scope, { startImmediately: true }),
          )
        }),
      )
  })
  return Service.of({
    start: (recovery, promptID, handoff) =>
      (recovery.pluginID === undefined
        ? Effect.gen(function* () {
            // Never hold the process-wide admission lock while waiting for a settling generation.
            const active = yield* current(recovery.childSessionID)
            return yield* admissions.serialized(startGeneration(recovery, promptID, active))
          })
        : startGeneration(recovery, promptID, handoff)
      ).pipe(Effect.setContext(context)),
    settle,
    current,
    settleOrphans: (childSessionID) =>
      settleOrphans({ jobs, admissions, poke: execution.poke }, childSessionID).pipe(Effect.asVoid),
    join: Effect.fn("SubagentJob.join")(function* (recovery, promptID, publish) {
      const info = yield* jobs.get(recovery.childSessionID)
      if (
        info?.status !== "running" ||
        info.generation !== recovery.generation ||
        ending.has(info.generation) ||
        closing.has(info.generation)
      )
        return false
      yield* execution.bindPrompt?.(info.generation, promptID) ?? Effect.void
      yield* publish
      if (admitted.get(info.generation)?.ids.has(promptID)) return true
      revisions.set(info.generation, (revisions.get(info.generation) ?? 0) + 1)
      yield* register(recovery, info, { id: promptID })
      yield* execution.wake(recovery.childSessionID)
      return true
    }),
    background: Effect.fn("SubagentJob.background")(function* (recovery: Recovery) {
      const info = yield* jobs.background(recovery.childSessionID)
      if (info) yield* notify(recovery, info.started_at)
    }),
    notify,
  })
})

export const layer = Layer.effect(Service, make)

export const node: LayerNode.Provider<Service, never, typeof Node.tags.values.global> = Node.makeGlobalNode({
  service: Service,
  layer,
  deps: [
    Session.node,
    Job.node,
    SubagentAdmissionStore.node,
    SessionExecution.node,
    Instance.node,
    SessionStore.node,
    Database.node,
    Bus.node,
  ],
})
