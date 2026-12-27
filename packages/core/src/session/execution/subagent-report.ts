export * as SubagentReport from "./subagent-report.js"

import { Automation } from "@opencode/schema/automation"
import { CodeModeAgents } from "../../codemode/agents.js"
import { Cause, Effect, Result } from "effect"
import type { Job } from "../../job.js"
import { SessionBackground } from "../background.js"
import { NotFoundError } from "../error.js"
import { SessionInbox } from "../inbox.js"
import { SessionMessage } from "../message.js"
import type { SessionSchema } from "../schema.js"
import type { SessionStore } from "../store.js"
import { SubagentCompletion } from "../subagent-completion.js"

export type Outcome =
  | { readonly type: "succeeded" }
  | { readonly type: "failed"; readonly error: { readonly message: string } }
  | { readonly type: "interrupted"; readonly reason: "user" | "shutdown" }

export type Period = {
  readonly startedSeq: number
  readonly boundGeneration?: number
  readonly held?: true
}

export type Deps = {
  readonly store: Pick<SessionStore.Interface, "get" | "turnFinalAssistantsAfter" | "release">
  readonly jobs: Job.Interface
  readonly inbox: Inbox
  /** Starts the parent's drain if its doorbell rings; the report's admission already rang it. */
  readonly poke: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /** Rings the Session's durable doorbell for its own pending inbox work. */
  readonly ring?: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /** Sessions genuinely draining: owned and not stopping, excluding settlement windows. */
  readonly draining: Effect.Effect<ReadonlySet<SessionSchema.ID>>
  /** Non-stopping active executions, including their settlement window; defaults to draining. */
  readonly active?: Effect.Effect<ReadonlySet<SessionSchema.ID>>
  /** Whether this process still owns an execution (including settlement) for the Session. */
  readonly isActive: (sessionID: SessionSchema.ID) => Effect.Effect<boolean>
  /** Resolves once this process owns no active execution for the Session. */
  readonly awaitIdle?: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /** Pending promotable inbox prompts in a Session's subtree; omitted in tests defaults to empty. */
  readonly pending?: (sessionID: SessionSchema.ID) => Effect.Effect<ReadonlyArray<SessionBackground.PendingInbox>>
}

/**
 * The single isolated branch point for failed-turn holding: today only a succeeded turn holds
 * its report, while a failed or cancelled turn reports immediately. Change this predicate to
 * hold those too without touching the rest of the defer/recheck flow.
 */
export const shouldHoldOutcome = (outcome: Outcome): boolean => outcome.type === "succeeded"

/** Narrow inbox admission so delivery does not depend on the full lifecycle service shape. */
export type Inbox = {
  readonly admit: (request: {
    readonly id: SessionMessage.ID
    readonly sessionID: SessionSchema.ID
    readonly item: SessionInbox.Item
    readonly wake?: boolean
  }) => Effect.Effect<unknown, SessionInbox.LifecycleConflict | NotFoundError>
}

type SettleOutcome = Exclude<Outcome, { readonly type: "interrupted"; readonly reason: "shutdown" }>

type Held = {
  readonly startedSeq: number | undefined
  readonly boundGeneration: number | undefined
  readonly outcome: SettleOutcome
}

type PostCommit =
  | { readonly type: "none" }
  | { readonly type: "cleanup"; readonly notificationID: SessionMessage.ID }
  | { readonly type: "deliver"; readonly report: Job.SubagentOutboxReport; readonly retireCursor?: number }

const buildReport = (
  jobState: Job.SubagentReportState,
  recovery: Extract<Job.Recovery, { kind: "subagent" }>,
  resolved: { readonly status: Exclude<Job.Status, "running">; readonly body: string },
): Job.SubagentOutboxReport => ({
  notificationID: jobState.mode === "background" ? jobState.notificationID : SessionMessage.ID.create(),
  recovery: { ...recovery, outstanding: [] },
  status: resolved.status,
  ...(resolved.status === "completed" ? { output: resolved.body } : { error: resolved.body }),
  ...(jobState.mode === "background" ? { startedAt: jobState.startedAt } : {}),
})

export const make = (deps: Deps) => {
  const periods = new Map<SessionSchema.ID, Period>()
  const held = new Map<SessionSchema.ID, Held>()
  const finishing = new Set<SessionSchema.ID>()
  const pendingRechecks = new Set<SessionSchema.ID>()
  let settledVersion = 0
  const pendingFor = (sessionID: SessionSchema.ID) =>
    deps.pending ? deps.pending(sessionID) : Effect.succeed([] as ReadonlyArray<SessionBackground.PendingInbox>)
  const blockingFor = (sessionID: SessionSchema.ID) =>
    SessionBackground.blocking(sessionID, {
      jobs: deps.jobs,
      store: deps.store,
      pending: pendingFor,
      active: deps.active ?? deps.draining,
    })

  const started = (sessionID: SessionSchema.ID, period: Period) => {
    periods.set(sessionID, period)
  }

  const bind = (sessionID: SessionSchema.ID, startedSeq: number, generation: number) => {
    const period = periods.get(sessionID)
    if (period?.startedSeq !== startedSeq || period.boundGeneration !== undefined) return
    periods.set(sessionID, { ...period, boundGeneration: generation })
  }

  const clear = (sessionID: SessionSchema.ID) => {
    periods.delete(sessionID)
    held.delete(sessionID)
  }

  const hold = (sessionID: SessionSchema.ID) => {
    const period = periods.get(sessionID)
    if (period) periods.set(sessionID, { ...period, held: true })
  }

  const isHeld = (sessionID: SessionSchema.ID) => periods.get(sessionID)?.held === true

  const periodStartSeq = (sessionID: SessionSchema.ID) => Effect.sync(() => periods.get(sessionID)?.startedSeq)

  const resolveBody = Effect.fnUntraced(function* (
    sessionID: SessionSchema.ID,
    outcome: SettleOutcome,
    startedSeq: number | undefined,
    mode: "background" | "none",
  ): Effect.fn.Return<
    | {
        readonly status: Exclude<Job.Status, "running">
        readonly body: string
        readonly includesAnswers?: true
      }
    | undefined
  > {
    const failure =
      outcome.type === "failed"
        ? { status: "error" as const, body: outcome.error.message }
        : outcome.type === "interrupted"
          ? { status: "cancelled" as const, body: "Subagent cancelled" }
          : undefined
    // Without a boundary we can't tell whether earlier replies have already been reported.
    if (failure && startedSeq === undefined) return failure
    // A corrupt message row must not abort the release or skip the outbox row.
    const assistants = yield* deps.store
      .turnFinalAssistantsAfter({ sessionID, afterSeq: startedSeq })
      .pipe(Effect.result)
    if (Result.isFailure(assistants)) return failure ?? { status: "error", body: assistants.failure.message }
    const answers = SubagentCompletion.texts(
      startedSeq === undefined ? assistants.success.slice(-1) : assistants.success,
      "",
    )
    if (failure)
      return answers
        ? { ...failure, body: SubagentCompletion.withUnreportedAnswers(failure.body, answers), includesAnswers: true }
        : failure
    if (assistants.success.length > 0) {
      return answers
        ? { status: "completed", body: answers, includesAnswers: true }
        : { status: "completed", body: SubagentCompletion.NO_TEXT }
    }
    // An empty wake or control-only period has no result to report unless a Job promised one.
    if (mode === "background") return { status: "completed", body: SubagentCompletion.NO_TEXT }
    return undefined
  })

  const hasInactiveWorkerAncestor = Effect.fnUntraced(function* (sessionID: SessionSchema.ID) {
    const seen = new Set<SessionSchema.ID>()
    let current: SessionSchema.ID | undefined = sessionID
    while (current !== undefined && !seen.has(current)) {
      seen.add(current)
      if (CodeModeAgents.isStopping(current)) return true
      const session: SessionSchema.Info | undefined = yield* deps.store.get(current)
      if (!session) return false
      if (CodeModeAgents.isClosedWorker(session.id, session.metadata)) return true
      current = session.parentID
    }
    return false
  })

  const deliverReport = Effect.fnUntraced(function* (
    report: Job.SubagentOutboxReport,
    options?: { readonly poke?: boolean },
  ) {
    const parentID = report.recovery.parentSessionID
    if (
      !(yield* deps.store.get(parentID)) ||
      CodeModeAgents.isStopping(report.recovery.childSessionID) ||
      (yield* hasInactiveWorkerAncestor(parentID))
    ) {
      yield* deps.jobs.completeBackground(report.notificationID)
      return
    }
    const unhold = Effect.gen(function* () {
      const info = yield* deps.jobs.get(report.recovery.childSessionID)
      if (info?.status === "running" && info.notificationID === report.notificationID)
        yield* deps.jobs.unhold(report.recovery.childSessionID)
    })
    yield* Effect.gen(function* () {
      const shouldWake = yield* SubagentCompletion.deliver(
        {
          report: (notice) =>
            deps.inbox.admit({
              id: notice.id ?? report.notificationID,
              sessionID: notice.sessionID,
              item: {
                type: "synthetic",
                payload: SessionInbox.SyntheticPayload.make({
                  text: notice.text,
                  description: notice.description,
                  metadata: notice.metadata,
                  origin: "subagent-report",
                }),
                delivery: "steer",
              },
              wake: notice.resume !== false,
            }),
        },
        deps.jobs,
        report,
      ).pipe(
        // Retain the outbox row: the conflict proves the notification ID is already
        // owned elsewhere, so deleting it would lose the report without admitting anything.
        Effect.catchTag("SessionInbox.LifecycleConflict", (conflict) =>
          Effect.logWarning("Subagent report notification ID conflicted in parent inbox", {
            childSessionID: report.recovery.childSessionID,
            parentSessionID: parentID,
            notificationID: report.notificationID,
            conflict,
          }).pipe(Effect.as(false)),
        ),
        // The parent may be deleted in the microsecond after the read above. Treat a missing parent
        // as acknowledged work (catch both typed NotFoundError from admission and any residual defect).
        Effect.catchTag("Session.NotFoundError", () =>
          deps.jobs.completeBackground(report.notificationID).pipe(Effect.as(false)),
        ),
        Effect.catchDefect((defect) =>
          deps.store
            .get(parentID)
            .pipe(
              Effect.flatMap((parent) =>
                parent === undefined
                  ? deps.jobs.completeBackground(report.notificationID).pipe(Effect.as(false))
                  : Effect.die(defect),
              ),
            ),
        ),
      )
      if (!shouldWake) return
      // Stateless: a stop that raced the admission silenced the doorbell, so this cannot revive the
      // parent, busy or idle. A reverted parent's doorbell stays muted until the revert clears.
      const parent = yield* deps.store.get(parentID)
      if (parent && !parent.revert && options?.poke !== false && !(yield* hasInactiveWorkerAncestor(parentID)))
        yield* deps.poke(parentID)
    }).pipe(Effect.ensuring(unhold))
  })

  const settleHeldReport = Effect.fnUntraced(function* (
    sessionID: SessionSchema.ID,
    record: Held,
    options: {
      readonly outcome: "held" | "cancelled"
      readonly stopTree?: Effect.Effect<void>
      readonly poke?: boolean
      readonly handoffGeneration?: string
    },
  ) {
    if (options.outcome === "held" && held.get(sessionID) !== record) return false
    if (finishing.has(sessionID)) {
      if (options.stopTree) yield* options.stopTree
      return false
    }
    finishing.add(sessionID)
    return yield* Effect.gen(function* () {
      const jobState = yield* deps.jobs.prepareSubagentReport(
        sessionID,
        record.boundGeneration,
        undefined,
        options.handoffGeneration,
      )
      if (options.handoffGeneration !== undefined && jobState.mode !== "background") return false
      if (options.stopTree) yield* options.stopTree
      if (jobState.mode === "foreground") {
        if (options.outcome === "held" && held.get(sessionID) !== record) return
        held.delete(sessionID)
        if (jobState.releaseHold) yield* jobState.releaseHold
        return
      }
      const child = yield* deps.store.get(sessionID)
      const parent = child?.parentID ? yield* deps.store.get(child.parentID) : undefined
      if (
        !child?.parentID ||
        !parent ||
        (options.outcome === "cancelled" && jobState.mode === "none") ||
        CodeModeAgents.isStopping(sessionID) ||
        (yield* hasInactiveWorkerAncestor(parent.id))
      ) {
        held.delete(sessionID)
        if (jobState.mode === "background") {
          yield* deps.jobs.deleteBackgroundRow(jobState.notificationID)
          yield* deps.jobs.completeBackground(jobState.notificationID)
        }
        return
      }
      const resolved = yield* resolveBody(
        sessionID,
        options.outcome === "cancelled" ? { type: "interrupted", reason: "user" } : record.outcome,
        record.startedSeq,
        jobState.mode === "background" ? "background" : "none",
      )
      if (!resolved) {
        held.delete(sessionID)
        if (jobState.mode === "background") yield* deps.jobs.completeBackground(jobState.notificationID)
        return
      }
      const recovery =
        jobState.mode === "background"
          ? jobState.recovery
          : {
              kind: "subagent" as const,
              parentSessionID: child.parentID,
              childSessionID: child.id,
              agent: child.agent ?? "subagent",
              description: child.title ?? "Subagent",
            }
      const report = buildReport(jobState, recovery, resolved)
      yield* deps.jobs.recordSubagentReport(report)
      held.delete(sessionID)
      yield* deliverReport(report, options.poke === undefined ? undefined : { poke: options.poke })
      return true
    }).pipe(Effect.ensuring(Effect.sync(() => void finishing.delete(sessionID))))
  })

  const finishHeld = Effect.fnUntraced(function* (
    sessionID: SessionSchema.ID,
    record: Held,
    options?: { readonly poke?: boolean },
  ) {
    yield* settleHeldReport(sessionID, record, {
      outcome: "held",
      ...(options?.poke === undefined ? {} : { poke: options.poke }),
    })
  })

  const finishForFollowUp = Effect.fnUntraced(function* (sessionID: SessionSchema.ID, generation: string) {
    const record = held.get(sessionID)
    if (!record || (yield* deps.isActive(sessionID))) return false
    // This busy period already succeeded. Report its own output without stopping or waiting for its background work.
    return (yield* settleHeldReport(sessionID, record, { outcome: "held", handoffGeneration: generation })) === true
  }, Effect.uninterruptible)

  const recheck: (
    sessionID: SessionSchema.ID,
    options?: { readonly restart?: boolean; readonly poke?: () => boolean },
  ) => Effect.Effect<void> = Effect.fnUntraced(function* (
    sessionID: SessionSchema.ID,
    options?: { readonly restart?: boolean; readonly poke?: () => boolean },
  ) {
    const record = held.get(sessionID)
    if (!record || CodeModeAgents.isStopping(sessionID)) return
    if (yield* deps.isActive(sessionID)) {
      if (!deps.awaitIdle || pendingRechecks.has(sessionID)) return
      pendingRechecks.add(sessionID)
      yield* deps.awaitIdle(sessionID).pipe(
        Effect.andThen(
          Effect.suspend(() => {
            pendingRechecks.delete(sessionID)
            return recheck(sessionID, options)
          }),
        ),
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.failCause(cause)
            : Effect.logWarning("Failed to recheck held subagent report after settlement", {
                sessionID,
                cause,
              }).pipe(Effect.asVoid),
        ),
        Effect.forkDetach({ startImmediately: true }),
      )
      return
    }
    const poke = options?.poke ? options.poke() : true
    const pending = yield* pendingFor(sessionID)
    if (options?.restart === true && pending.length > 0) {
      const own = pending.filter((item) => item.sessionID === sessionID)
      if (own.length === 0) return
      if (deps.ring) yield* deps.ring(sessionID)
      if (poke) yield* deps.poke(sessionID)
      return
    }
    const blocking = yield* blockingFor(sessionID)
    if (blocking.length > 0) return
    yield* finishHeld(sessionID, record, { poke })
  })

  const recheckAll = Effect.fn("SubagentReport.recheckAll")(function* () {
    settledVersion++
    for (const sessionID of [...held.keys()]) {
      yield* recheck(sessionID).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.failCause(cause)
            : Effect.logWarning("Failed to recheck held subagent report", { sessionID, cause }).pipe(Effect.asVoid),
        ),
      )
    }
  })

  const restoreHeld = Effect.fnUntraced(function* (sessionID: SessionSchema.ID, afterSeq?: number) {
    if (held.has(sessionID)) return
    held.set(sessionID, { startedSeq: afterSeq, boundGeneration: undefined, outcome: { type: "succeeded" } })
  })

  const cancelIdle = Effect.fnUntraced(function* (
    sessionID: SessionSchema.ID,
    stop: Effect.Effect<void>,
    report: boolean,
  ) {
    const record = held.get(sessionID)
    if (!record) return
    // Remove held state before stopping the tree so settlement listeners cannot report success.
    held.delete(sessionID)
    const stopTree = stop.pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.failCause(cause)
          : Effect.logWarning("Failed to stop held subagent tree", { sessionID, cause }).pipe(Effect.asVoid),
      ),
    )
    if (!report) {
      yield* stopTree
      return
    }
    yield* settleHeldReport(sessionID, record, { outcome: "cancelled", stopTree })
  })

  const prepare = Effect.fnUntraced(function* (sessionID: SessionSchema.ID, outcome: SettleOutcome) {
    const period = periods.get(sessionID)
    periods.delete(sessionID)
    const priorHeld = held.get(sessionID)
    const initial = yield* deps.store.get(sessionID)
    const marker = initial ? CodeModeAgents.sessionMarker(sessionID, initial.metadata) : undefined
    const job = yield* deps.jobs.currentGeneration(sessionID)
    const liveJob = job?.running === true
    const reportEligible =
      initial?.parentID !== undefined && !Automation.isRunSession(sessionID) && (marker === undefined || liveJob)
    const savedAfterSeq = reportEligible ? job?.unreportedAfterSeq : undefined
    if (shouldHoldOutcome(outcome) && reportEligible) {
      const startedSeq = priorHeld ? priorHeld.startedSeq : (savedAfterSeq ?? period?.startedSeq)
      const boundGeneration = period?.boundGeneration ?? priorHeld?.boundGeneration
      let provisioned = false
      let heldNow = false
      while (true) {
        const version = settledVersion
        const blocking = yield* blockingFor(sessionID)
        if (blocking.length === 0) {
          held.delete(sessionID)
          break
        }
        if (version !== settledVersion) continue
        if (initial?.parentID === undefined) break
        held.set(sessionID, { startedSeq, boundGeneration, outcome })
        if (!provisioned) {
          if (liveJob) {
            yield* deps.jobs.hold(sessionID, startedSeq)
          } else {
            const recovery = {
              kind: "subagent" as const,
              parentSessionID: initial.parentID,
              childSessionID: sessionID,
              agent: initial.agent ?? "subagent",
              description: initial.title ?? "Subagent",
              ...(startedSeq === undefined ? {} : { afterSeq: startedSeq }),
            }
            yield* deps.jobs.start({
              id: sessionID,
              type: "subagent",
              title: recovery.description,
              recovery,
              background: true,
              held: true,
              run: deps.jobs.awaitHeld(sessionID).pipe(Effect.as("")),
            })
          }
          provisioned = true
        }
        if (version === settledVersion) {
          heldNow = true
          break
        }
      }
      if (heldNow) {
        return {
          mode: liveJob ? ("background" as const) : ("none" as const),
          commit: () => deps.store.release(sessionID),
          deliver: Effect.void,
        }
      }
    }
    const cursor = priorHeld ? priorHeld.startedSeq : (savedAfterSeq ?? period?.startedSeq)
    const boundGeneration = period?.boundGeneration ?? priorHeld?.boundGeneration
    if (priorHeld) held.delete(sessionID)
    const jobState = yield* deps.jobs.prepareSubagentReport(
      sessionID,
      boundGeneration,
      period === undefined && outcome.type === "interrupted" && outcome.reason === "user",
    )
    if (jobState.mode === "foreground") {
      return {
        mode: jobState.mode,
        commit: () => deps.store.release(sessionID),
        deliver: jobState.releaseHold ?? Effect.void,
      }
    }
    // An automation run's child or a Code Mode agent() child finishes quietly; only a follow-up the parent sent through a Job reports back.
    if (
      (!initial?.parentID || Automation.isRunSession(sessionID) || marker !== undefined) &&
      jobState.mode === "none"
    ) {
      return {
        mode: jobState.mode,
        commit: () => deps.store.release(sessionID),
        deliver: Effect.void,
      }
    }
    const box: { postCommit: PostCommit } = { postCommit: { type: "none" } }

    // Runs inside Bus.publish's BEGIN IMMEDIATE transaction: pure flat db.* + Clock only.
    // Never touch Job's SynchronizedRef or open a nested transaction here.
    const commit = () =>
      Effect.gen(function* () {
        box.postCommit = { type: "none" }
        yield* deps.store.release(sessionID)
        const child = yield* deps.store.get(sessionID)
        const parent = child?.parentID ? yield* deps.store.get(child.parentID) : undefined
        if (
          !child?.parentID ||
          !parent ||
          CodeModeAgents.isStopping(sessionID) ||
          (yield* hasInactiveWorkerAncestor(parent.id))
        ) {
          if (jobState.mode === "background") {
            yield* deps.jobs.deleteBackgroundRow(jobState.notificationID)
            box.postCommit = { type: "cleanup", notificationID: jobState.notificationID }
          }
          return
        }
        const member =
          jobState.mode === "none" ? yield* deps.jobs.completionMember(child.parentID, child.id) : undefined
        const resolved = yield* resolveBody(
          sessionID,
          outcome,
          outcome.type === "succeeded" || priorHeld ? cursor : savedAfterSeq,
          member ? "background" : jobState.mode === "background" ? "background" : "none",
        )
        if (!resolved) return
        const recovery =
          jobState.mode === "background"
            ? jobState.recovery
            : {
                kind: "subagent" as const,
                parentSessionID: child.parentID,
                childSessionID: child.id,
                agent: child.agent ?? "subagent",
                description: child.title ?? "Subagent",
                ...(member ? { completionMember: member } : {}),
              }
        const report = buildReport(jobState, recovery, resolved)
        yield* deps.jobs.recordSubagentReport(report)
        const retireCursor = resolved.includesAnswers && savedAfterSeq !== undefined && cursor === savedAfterSeq
          ? job?.generation : undefined
        box.postCommit = { type: "deliver", report, retireCursor }
      })

    const deliver = Effect.uninterruptible(
      Effect.suspend(() => {
        const current = box.postCommit
        if (current.type === "none") return Effect.void
        if (current.type === "cleanup") return deps.jobs.completeBackground(current.notificationID)
        return (current.retireCursor === undefined
          ? Effect.void : deps.jobs.retireSubagentCursor(sessionID, current.retireCursor)
        ).pipe(Effect.andThen(deliverReport(current.report)))
      }),
    )

    return { mode: jobState.mode, commit, deliver }
  })

  return {
    started,
    bind,
    clear,
    hold,
    isHeld,
    periodStartSeq,
    prepare,
    recheck,
    recheckAll,
    restoreHeld,
    finishForFollowUp,
    cancelIdle,
  }
}
