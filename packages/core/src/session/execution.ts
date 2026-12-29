export * as SessionExecution from "./execution.js"

import { Cause, Clock, Context, Effect, Exit, Layer } from "effect"
import { Bus } from "../bus.js"
import { CodeModeJob } from "../codemode/job.js"
import { Database } from "../database/database.js"
import { Job } from "../job.js"
import { Instance } from "../instance/service.js"
import { SessionBackground } from "./background.js"
import { SessionCompaction } from "./compaction.js"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { SessionDoorbell } from "./doorbell.js"
import { SessionEvent } from "./event.js"
import { SessionInbox } from "./inbox.js"
import { SubagentReport } from "./execution/subagent-report.js"
import { SessionProjector } from "./projector.js"
import { SessionRunCoordinator } from "./run-coordinator.js"
import { SessionRunner } from "./runner/index.js"
import { SessionSchema } from "./schema.js"
import { SessionStore } from "./store.js"
import { SessionSynthetic } from "./synthetic.js"
import { toSessionError } from "./to-session-error.js"
import { SessionInterruptJournal } from "./interrupt-journal.js"
import { SessionMessage } from "./message.js"
import { KV } from "../kv.js"

export interface Interface {
  /** Snapshots active execution owned by this process. */
  readonly active: Effect.Effect<ReadonlySet<SessionSchema.ID>>
  /** Checks process-local ownership, including interruption cleanup and terminal settlement. */
  readonly isActive: (sessionID: SessionSchema.ID) => Effect.Effect<boolean>
  /**
   * Starts execution while idle or joins the active execution. `continued` picks up a turn a
   * restart interrupted, so queued prompts keep waiting until that turn ends.
   */
  readonly resume: (
    sessionID: SessionSchema.ID,
    options?: { readonly continued?: boolean },
  ) => Effect.Effect<void, SessionRunner.RunError>
  /**
   * The durable sequence where the Session's current busy period started, if one is bound.
   * Sequence-bounded lookups use it to find only work created by this period.
   */
  readonly periodStartSeq: (sessionID: SessionSchema.ID) => Effect.Effect<number | undefined>
  readonly bindJob: (sessionID: SessionSchema.ID, generation: string) => Effect.Effect<void>
  readonly bindPrompt?: (generation: string, promptID: SessionMessage.ID) => Effect.Effect<void>
  readonly releaseGeneration?: (generation: string) => Effect.Effect<void>
  /**
   * Rings the Session's doorbell for newly recorded work, then pokes it. Repeated wakeups may
   * coalesce. Callers whose admission already rang the doorbell in its own transaction poke instead.
   */
  readonly wake: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /** Starts a drain if the Session's doorbell rings and nothing is draining it. Never rings. */
  readonly poke: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /**
   * Interrupt active work owned by this process, silencing its doorbell even when idle. Nothing
   * revives afterwards unless `resume` finds control work to continue and rings the doorbell; once
   * rung, queued prompts drain in normal order after that work finishes. Resolves once the interruption
   * is accepted; cleanup settles asynchronously in the execution fiber. Returns whether an active
   * execution was interrupted. Compose with `awaitIdle` when settlement matters.
   */
  readonly interrupt: (
    sessionID: SessionSchema.ID,
    options?: {
      readonly resume?: boolean
    },
  ) => Effect.Effect<boolean>
  /** Resolves once this process owns no active execution for the Session. Returns immediately when idle and never starts work. */
  readonly awaitIdle: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /** Rechecks a held subagent report after blocking work settles or is cancelled. */
  readonly recheckSubagent?: (
    sessionID: SessionSchema.ID,
    options?: { readonly restart?: boolean; readonly poke?: () => boolean },
  ) => Effect.Effect<void>
  /** Clears a ringing doorbell when the inbox has nothing drainable left. */
  readonly silenceIdle?: (sessionID: SessionSchema.ID) => Effect.Effect<boolean>
  /** Rechecks every held subagent report after blocking inbox work is cancelled. */
  readonly recheckSubagentReports?: () => Effect.Effect<void>
  /** Restores held-report bookkeeping for a rehydrated unclaimed subagent row after restart. */
  readonly restoreHeldSubagent?: (sessionID: SessionSchema.ID, afterSeq?: number) => Effect.Effect<void>
  /** Closes only the matching idle host report. Caller holds the child's inbox lock through the new start. */
  readonly finishHeldSubagent?: (sessionID: SessionSchema.ID, generation: string) => Effect.Effect<boolean>
  /** Stops a cancelled idle held subagent's tree and optionally delivers its cancelled report. */
  readonly cancelIdleSubagent?: (
    sessionID: SessionSchema.ID,
    stop: Effect.Effect<void>,
    options: { readonly report: boolean },
  ) => Effect.Effect<void>
  /**
   * Interrupts the Session's active execution, then runs `callback` with the interrupted boundary so the plugin can
   * admit a continuation. A recovery that does not commit one never leaves an interactive Session interrupted: the
   * host admits a same-model continuation itself, unless the user stopped it or newer input moved the boundary.
   * A delegated generation instead ends in failure so its parent is told.
   */
  readonly recover: (input: { readonly sessionID: SessionSchema.ID; readonly owner: SessionInterruptJournal.Owner }, callback: (boundaryID: SessionMessage.ID) => Effect.Effect<boolean, unknown>) => Effect.Effect<boolean, unknown>
  readonly closeRecovery: (owner: SessionInterruptJournal.Owner) => Effect.Effect<void>
  readonly recovery: (sessionID: SessionSchema.ID, generation?: string) => Effect.Effect<"committed" | undefined, Error>
  readonly recoveryAdmission: (sessionID: SessionSchema.ID, boundaryID: SessionMessage.ID, owner: SessionInterruptJournal.Owner) => Effect.Effect<SessionInterruptJournal.Admission | undefined>
}

/** Routes execution from a Session ID to its selected instance's runner. */
export class Service extends Context.Service<Service, Interface>()("@opencode/SessionExecution") {}

type InterruptReason = "user" | "shutdown" | `recovery:${string}`

/** Rolls back `Execution.Started` when a stop silenced the doorbell before the start could take it. */
class Silenced {
  readonly _tag = "Silenced" as const
}

const RECOVERY_RESUME_TEXT =
  "The previous model request was interrupted for recovery and no recovery continued it. Continue the task from the current state. Tool calls that already completed are in the transcript; do not repeat them unless a result is missing."

export function terminal(exit: Exit.Exit<void, SessionRunner.RunError>, reason?: InterruptReason) {
  if (Exit.isSuccess(exit)) return { type: "succeeded" as const }
  if (Cause.hasInterrupts(exit.cause)) return { type: "interrupted" as const, reason: reason ?? "shutdown" }
  return { type: "failed" as const, error: toSessionError(Cause.squash(exit.cause)) }
}

/** Process-local execution: drains run in this process using the selected instance. */
export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const store = yield* SessionStore.Service
    const instances = yield* Instance.Service
    const bus = yield* Bus.Service
    const jobs = yield* Job.Service
    const inbox = yield* SessionInbox.Service
    const scope = yield* Effect.scope
    const journal = yield* SessionInterruptJournal.make(yield* KV.Service)
    const generationPrompts = new Map<string, Set<SessionMessage.ID>>()
    const db = (yield* Database.Service).db
    const logLifecycle = <A>(sessionID: SessionSchema.ID, effect: Effect.Effect<A>) =>
      effect.pipe(
        Effect.tapCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Effect.logError("Failed to publish Session execution lifecycle", cause).pipe(
                Effect.annotateLogs({ sessionID }),
              ),
        ),
      )
    const reportLifecycle = <A>(sessionID: SessionSchema.ID, effect: Effect.Effect<A>) =>
      logLifecycle(sessionID, effect).pipe(Effect.asVoid)
    // Write-ahead claim: starting records the durable intent that a turn is in flight, in the same
    // transaction as the started event, and moves the doorbell into it. Terminals release it —
    // except shutdown interruption, which preserves the claim so the next server start resumes the
    // turn. A claim that survives with no terminal is the signature of a process that died without
    // teardown (crash, SIGKILL, eviction); recovery is a property of the database, never of a
    // shutdown hook that may not run. An unforced start with nothing to take was silenced by a
    // stop: it rolls back and publishes nothing.
    // A start that a stop overtook (`live` is false) takes nothing: the doorbell belongs to the
    // stop, and settlement reads it for any successor.
    const claimOnCommit = (sessionID: SessionSchema.ID, force: boolean, live: () => boolean, continued: boolean) => ({
      commit: () =>
        Effect.gen(function* () {
          // Continuing an interrupted turn keeps any doorbell admitted after the crash so a failed
          // Continue does not strand queued work behind a parked prompt.
          if (continued) {
            yield* store.claim(sessionID)
            return
          }
          if (!live()) {
            if (!force) return yield* Effect.fail(new Silenced())
            yield* store.claim(sessionID)
            return
          }
          const taken = yield* SessionDoorbell.claimAndTake(db, sessionID, Date.now())
          if (!force && !taken) return yield* Effect.fail(new Silenced())
          if (!taken) yield* store.claim(sessionID)
        }),
    })
    // Clears a ringing doorbell when the inbox has nothing for it to drain, in one transaction so an
    // admission either lands before the check (and keeps it ringing) or rings again after it.
    const silenceIdle = (sessionID: SessionSchema.ID) =>
      db
        .transaction(() =>
          Effect.gen(function* () {
            if (!(yield* SessionDoorbell.peek(db, sessionID))) return false
            const boundary = yield* SessionInbox.boundary(db, sessionID, "input")
            if (boundary._tag !== "Empty") return false
            yield* SessionDoorbell.silence(db, sessionID)
            return true
          }),
        )
        .pipe(Effect.orDie)
    const releaseOnCommit = (sessionID: SessionSchema.ID) => ({ commit: () => store.release(sessionID) })
    // The report coordinator is built first so the run coordinator's hooks can use it, while its
    // poke and draining dependencies bind late to the coordinator the hooks belong to.
    const holder: {
      coordinator?: SessionRunCoordinator.Coordinator<SessionSchema.ID, SessionRunner.RunError, InterruptReason>
    } = {}
    const poke = (sessionID: SessionSchema.ID) =>
      Effect.suspend(() => (holder.coordinator ? holder.coordinator.poke(sessionID) : Effect.void))
    const background = CodeModeJob.make(jobs, SessionSynthetic.make(store, inbox, poke), scope)
    const subagentReport = SubagentReport.make({
      store,
      jobs,
      inbox,
      poke,
      ring: (sessionID) => SessionDoorbell.ring(db, sessionID),
      draining: Effect.suspend<ReadonlySet<SessionSchema.ID>, never, never>(() =>
        holder.coordinator ? holder.coordinator.draining : Effect.succeed(new Set<SessionSchema.ID>()),
      ),
      active: Effect.suspend<ReadonlySet<SessionSchema.ID>, never, never>(() =>
        holder.coordinator ? holder.coordinator.activeNonStopping : Effect.succeed(new Set<SessionSchema.ID>()),
      ),
      isActive: (sessionID) =>
        Effect.suspend<boolean, never, never>(() =>
          holder.coordinator ? holder.coordinator.isActive(sessionID) : Effect.succeed(false),
        ),
      awaitIdle: (sessionID) =>
        Effect.suspend<void, never, never>(() =>
          holder.coordinator ? holder.coordinator.awaitIdle(sessionID) : Effect.void,
        ),
      pending: (sessionID) => SessionBackground.pendingInbox(db, store, sessionID),
    })
    yield* Effect.acquireRelease(
      jobs.onSettled(() => subagentReport.recheckAll()),
      (unsubscribe) => unsubscribe,
    )
    // Stops the Session's background summary without booting an instance that holds none. Forked, so an interrupt
    // never waits on an instance still booting, but only after reading the Session: a removal deletes it next.
    const cancelCompaction = (sessionID: SessionSchema.ID) =>
      Effect.gen(function* () {
        const session = yield* store.get(sessionID)
        if (!session) return
        yield* Effect.gen(function* () {
          if (instances.live && !(yield* instances.live(session))) return
          yield* SessionCompaction.Service.use((compaction) => compaction.cancel(sessionID)).pipe(
            instances.provide(session),
          )
        }).pipe(
          Effect.ignoreCause({ log: "Warn", message: "Failed to stop background compaction" }),
          Effect.forkIn(scope),
        )
      })
    // Why a Session's execution is being interrupted, read from the coordinator once it exists.
    let interruption: (sessionID: SessionSchema.ID) => InterruptReason | undefined = () => undefined
    // Stops a running execution as a user's stop, silencing its doorbell without resuming control work.
    const stop = (sessionID: SessionSchema.ID, reason: InterruptReason) =>
      db
        .transaction(() =>
          Effect.gen(function* () {
            yield* SessionDoorbell.silence(db, sessionID)
            return yield* coordinator.interrupt(sessionID, reason)
          }),
        )
        .pipe(Effect.orDie)
    const reconcile = yield* Effect.cached(Effect.forEach(journal.abandoned(), (attempt) => Effect.gen(function* () {
      const sessionID = SessionSchema.ID.make(attempt.record.sessionID)
      yield* bus.publish(SessionEvent.Execution.Failed, { sessionID, error: toSessionError(new Error("Recovery abandoned by host restart")) }, {
        commit: () => journal.finish(attempt, "failed", "Recovery abandoned by host restart").pipe(Effect.andThen(store.release(sessionID))),
      })
    }), { discard: true }))
    const drain = Effect.fnUntraced(function* (
      sessionID: SessionSchema.ID,
      at: SessionRunner.Position,
    ): Effect.fn.Return<void, SessionRunner.RunError> {
      const session = yield* store.get(sessionID)
      if (!session) return yield* Effect.die(new Error(`Session not found: ${sessionID}`))
      const result = yield* Effect.gen(function* () {
        return yield* SessionRunner.Service.use((runner) =>
          runner.drain({
            sessionID,
            at,
            promotable: "input",
            interruption: () => {
              const reason = interruption(sessionID)
              if (reason === undefined || reason === "shutdown") return reason
              return "user"
            },
            stopReason: (reason) => stop(sessionID, reason),
          }),
        )
      }).pipe(
        Effect.provideServiceEffect(CodeModeJob.Current, background),
        instances.provide(session),
        Effect.tapCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Effect.logError("Failed to drain Session", cause).pipe(Effect.annotateLogs({ sessionID })),
        ),
      )
      return yield* SessionRunner.DrainResult.$match(result, {
        Complete: () => Effect.void,
        Moved: (result) => drain(sessionID, result.at),
        Reloaded: (result) => drain(sessionID, result.at),
      })
    })
    const coordinator = yield* SessionRunCoordinator.make<SessionSchema.ID, SessionRunner.RunError, InterruptReason>({
      doorbell: {
        ring: (sessionID) => SessionDoorbell.ring(db, sessionID),
        peek: (sessionID) => SessionDoorbell.peek(db, sessionID),
        // Serialized with `interrupt`'s transaction, so a stop either precedes the take (and the
        // doorbell is the stop's) or follows it (and the taken work belongs to the stopped intent).
        take: (sessionID, live) =>
          db
            .transaction(() =>
              Effect.suspend(() => (live() ? SessionDoorbell.take(db, sessionID) : Effect.succeed(false))),
            )
            .pipe(Effect.orDie),
      },
      started: (sessionID, force, live, continued) =>
        inbox.serialized(sessionID, Effect.gen(function* () {
          // Bind before the started publication yields to SQLite so a cancel arriving during
          // that window still matches this generation.
          const before = yield* jobs.currentGeneration(sessionID)
          const event = yield* bus
            .publish(SessionEvent.Execution.Started, { sessionID }, claimOnCommit(sessionID, force, live, continued))
            .pipe(Effect.catchTag("Silenced", () => Effect.succeed(undefined)))
          if (event === undefined) return "silenced" as const
          const bound = before?.running ? before : yield* jobs.currentGeneration(sessionID)
          subagentReport.started(sessionID, {
            startedSeq: event.durable.seq,
            boundGeneration: bound?.running ? bound.generation : undefined,
          })
          return true
        })).pipe((effect) => logLifecycle(sessionID, effect)),
      drain: (sessionID, force, continued) =>
        Effect.gen(function* () {
          const at: SessionRunner.Position = continued
            ? { _tag: "Continue", step: 1 }
            : { _tag: "Fresh", forced: force }
          const reach = SessionRunner.reach(at, true, "input")
          const before = yield* SessionInbox.boundary(db, sessionID, reach)
          const exit = yield* drain(sessionID, at).pipe(Effect.exit)
          if (Exit.isFailure(exit) && !Cause.hasInterrupts(exit.cause)) {
            // A failed drain that consumed work can leave a control item or a queued prompt behind
            // with no ring of its own, so settlement would end the busy period and strand it. Ring
            // for it; an untouched head would only repeat what just failed. Serialized with stop
            // in one transaction so a user interrupt that raced the failure cannot be re-rung.
            yield* db
              .transaction(() =>
                Effect.gen(function* () {
                  if (interruption(sessionID) !== undefined) return
                  const after = yield* SessionInbox.boundary(db, sessionID, reach)
                  if (SessionInbox.head(before)?.id !== SessionInbox.head(after)?.id && SessionInbox.drainable(after))
                    yield* SessionDoorbell.ring(db, sessionID)
                }),
              )
              .pipe(Effect.orDie)
          }
          return yield* exit
        }),
      silenceIdle,
      // One terminal observation per busy period, covering every coalesced drain.
      settled: (sessionID, exit, reason) =>
        reportLifecycle(
          sessionID,
          Effect.gen(function* () {
            const outcome = terminal(exit, reason)
            if (outcome.type === "interrupted" && outcome.reason === "shutdown") {
              subagentReport.clear(sessionID)
              // Shutdown keeps the claim and the running Job row for restart continuity.
              yield* bus.publish(SessionEvent.Execution.Interrupted, { sessionID, reason: "shutdown" })
              return
            }
            const attempt = journal.get(sessionID)
            const recovering = outcome.type === "interrupted" && outcome.reason === `recovery:${attempt?.record.id}`
            if (recovering) {
              const held = yield* inbox.serialized(sessionID, Effect.gen(function* () {
                if (attempt?.record.phase !== "held") return false
                yield* bus.publish(SessionEvent.Execution.Interrupted, { sessionID, reason: "user" }, releaseOnCommit(sessionID))
                subagentReport.hold(sessionID)
                return true
              }))
              if (held) return
            }
            const settledOutcome = recovering && attempt?.record.phase === "failed"
              ? { type: "failed" as const, error: toSessionError(new Error(attempt.record.error ?? "Recovery abandoned")) }
              : outcome.type === "interrupted" ? { type: "interrupted" as const, reason: "user" as const } : outcome
            // Claim the Job generation before cancelling it so the settlement commit owns its outbox row.
            const settlement = yield* subagentReport.prepare(sessionID, settledOutcome)
            if (settledOutcome.type === "interrupted") {
              yield* jobs.cancel(sessionID)
              if (yield* jobs.isCancelled(sessionID)) yield* jobs.cancelManagedShells(sessionID)
            }
            const publish: Effect.Effect<unknown> = publishTerminal(bus, sessionID, settledOutcome, settlement.commit)
            // A claimed Job skips its own persistence. If both publications roll back, save
            // the idle summary, claim release and outbox together without the event.
            const fallback = Effect.fnUntraced(function* (error: unknown) {
              yield* Effect.logError("Failed to publish subagent terminal event", { sessionID, error })
              const time = yield* Clock.currentTimeMillis
              yield* db
                .transaction(
                  () =>
                    SessionProjector.setIdle(db, sessionID, { outcome: settledOutcome.type, time }).pipe(
                      Effect.andThen(settlement.commit),
                    ),
                  { behavior: "immediate" },
                )
                .pipe(Effect.orDie)
            })
            yield* settlement.mode === "background"
              ? publish.pipe(
                  Effect.catchDefect(() => publish.pipe(Effect.delay("100 millis"))),
                  Effect.catchDefect(fallback),
                )
              : publish
            // Post-commit delivery is best effort: a retained outbox marker is recovered on the
            // next restart, and a delivery defect must not fail the settled hook.
            yield* settlement.deliver.pipe(
              Effect.ignoreCause({ log: "Error", message: "Subagent report delivery failed" }),
            )
          }),
        ),
    })
    holder.coordinator = coordinator

    interruption = coordinator.interruption
    const failRecovery = (attempt: SessionInterruptJournal.Attempt, error: string) => inbox.serialized(SessionSchema.ID.make(attempt.record.sessionID), Effect.gen(function* () {
      if (attempt.record.phase !== "held") return
      const sessionID = SessionSchema.ID.make(attempt.record.sessionID)
      const [newest] = yield* store.messages({ sessionID, order: "desc", limit: 1 }).pipe(Effect.orDie)
      if (newest?.id === attempt.record.boundaryID && !(yield* coordinator.isActive(sessionID))) {
        const outcome = { type: "failed" as const, error: toSessionError(new Error(error)) }
        const settlement = yield* subagentReport.prepare(sessionID, outcome)
        yield* publishTerminal(bus, sessionID, outcome, settlement.commit)
        yield* settlement.deliver.pipe(Effect.ignoreCause({ log: "Error", message: "Subagent report delivery failed" }))
      }
      yield* journal.finish(attempt, "failed", error)
    }))
    // A delegated generation ends with its recovery so its parent is told; only an interactive Session resumes itself.
    const resumeRecovery = (attempt: SessionInterruptJournal.Attempt) => Effect.gen(function* () {
      const { boundaryID, generation } = attempt.record
      if (attempt.record.phase !== "held" || generation !== null || boundaryID === null) return false
      const sessionID = SessionSchema.ID.make(attempt.record.sessionID)
      const outcome = yield* inbox.admitAfter({
        sessionID,
        boundaryID: SessionMessage.ID.make(boundaryID),
        id: SessionMessage.ID.create(),
        text: RECOVERY_RESUME_TEXT,
        outcomes: ["interrupted"],
        pending: "prior-reports",
        authority: Effect.sync(() => attempt.record.phase === "held"),
        commit: () => journal.commit(attempt).pipe(Effect.andThen(store.claim(sessionID))),
        admitted: Effect.gen(function* () {
          if (!(yield* store.get(sessionID))?.revert) yield* poke(sessionID)
          yield* journal.committed(attempt)
        }),
      })
      return outcome === "admitted"
    })
    const settleRecovery = (attempt: SessionInterruptJournal.Attempt, error: string) =>
      resumeRecovery(attempt).pipe(Effect.flatMap((resumed) => (resumed ? Effect.void : failRecovery(attempt, error))))

    return Service.of({
      active: reconcile.pipe(Effect.andThen(coordinator.active)),
      isActive: coordinator.isActive,
      periodStartSeq: subagentReport.periodStartSeq,
      bindJob: (sessionID, generation) => Effect.gen(function* () {
        const captured = yield* coordinator.capture(sessionID)
        const startedSeq = yield* subagentReport.periodStartSeq(sessionID)
        if (!captured || startedSeq === undefined) return
        const current = yield* jobs.currentGeneration(sessionID, generation)
        if (current?.running) subagentReport.bind(sessionID, startedSeq, current.generation)
      }),
      bindPrompt: (generation, promptID) =>
        Effect.sync(() => {
          const ids = generationPrompts.get(generation)
          if (ids) ids.add(promptID)
          else generationPrompts.set(generation, new Set([promptID]))
        }),
      releaseGeneration: (generation) =>
        Effect.sync(() => {
          generationPrompts.delete(generation)
        }),
      interrupt: (sessionID, options) =>
        Effect.gen(function* () {
          const captured = yield* coordinator.capture(sessionID)
          const startedSeq = yield* subagentReport.periodStartSeq(sessionID)
          if (captured && startedSeq !== undefined) {
            const current = yield* jobs.currentGeneration(sessionID)
            if (current?.running) subagentReport.bind(sessionID, startedSeq, current.generation)
          }
          const cancellation = yield* inbox.serialized(sessionID, Effect.gen(function* () {
            const attempt = journal.get(sessionID)
            const held = attempt?.record.phase === "held"
            if (held) yield* journal.finish(attempt, "cancelled", "Recovery revoked by cancellation")
          const { interrupted, resumable } = yield* db
            .transaction(() =>
              Effect.gen(function* () {
                // `resume` checks the control boundary to decide whether to ring. Once rung, the
                // boolean doorbell drains queued prompts in order after the control work finishes.
                const next = options?.resume ? yield* SessionInbox.boundary(db, sessionID, "control") : undefined
                const resumable = next?._tag === "Control" || next?._tag === "Promote"
                yield* SessionDoorbell.silence(db, sessionID)
                if (resumable) yield* SessionDoorbell.ring(db, sessionID)
                return { interrupted: yield* coordinator.interrupt(sessionID, "user"), resumable }
              }),
            )
            .pipe(Effect.orDie)
            if (!held) return { interrupted, resumable }
            if (!subagentReport.isHeld(sessionID)) return { interrupted, resumable, held: attempt }
            const outcome = { type: "interrupted" as const, reason: "user" as const }
            const settlement = yield* subagentReport.prepare(sessionID, outcome)
            yield* publishTerminal(bus, sessionID, outcome, settlement.commit)
            return { interrupted, resumable, held: attempt, delivery: settlement.deliver }
          }))
          if (cancellation.delivery)
            yield* cancellation.delivery.pipe(Effect.ignoreCause({ log: "Error", message: "Subagent report delivery failed" }))
          if (cancellation.held) {
            yield* jobs.cancel(sessionID, cancellation.held.record.generation ?? undefined, { execution: "already-interrupted" })
            yield* journal.signal(cancellation.held)
          }
          if (cancellation.resumable) yield* coordinator.poke(sessionID)
          // A background summary outlives the turn that started it, so stop it even when the Session is idle.
          yield* cancelCompaction(sessionID)
          return cancellation.interrupted
        }),
      resume: (sessionID, options) => reconcile.pipe(Effect.andThen(coordinator.run(sessionID, options))),
      wake: (sessionID) => reconcile.pipe(Effect.andThen(coordinator.wake(sessionID))),
      poke: (sessionID) => reconcile.pipe(Effect.andThen(coordinator.poke(sessionID))),
      awaitIdle: coordinator.awaitIdle,
      silenceIdle,
      recheckSubagent: (sessionID, options) =>
        subagentReport
          .recheck(sessionID, options)
          .pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.failCause(cause)
                : Effect.logWarning("Failed to recheck held subagent", { sessionID, cause }).pipe(Effect.asVoid),
            ),
          ),
      recheckSubagentReports: () => subagentReport.recheckAll(),
      restoreHeldSubagent: (sessionID, afterSeq) => subagentReport.restoreHeld(sessionID, afterSeq),
      finishHeldSubagent: subagentReport.finishForFollowUp,
      cancelIdleSubagent: (sessionID, stop, options) =>
        subagentReport
          .cancelIdle(sessionID, stop, options.report)
          .pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.failCause(cause)
                : Effect.logWarning("Failed to cancel held subagent", { sessionID, cause }).pipe(Effect.asVoid),
            ),
          ),
      recover: (input, callback) => Effect.acquireUseRelease(
        inbox.serialized(input.sessionID, Effect.gen(function* () {
          const captured = yield* coordinator.capture(input.sessionID)
          if (!captured) return undefined
          const info = yield* jobs.get(input.sessionID)
          const attempt = yield* journal.begin(input.sessionID, input.owner, info?.status === "running" ? info.generation : undefined)
          if (!attempt) return undefined
          const [watermark] = yield* store.messages({ sessionID: input.sessionID, order: "desc", limit: 1 })
          const interrupted = yield* db
            .transaction(() =>
              captured
                .interrupt(`recovery:${attempt.record.id}`)
                .pipe(
                  Effect.tap((accepted) => (accepted ? SessionDoorbell.silence(db, input.sessionID) : Effect.void)),
                ),
            )
            .pipe(Effect.orDie)
          if (!interrupted) {
            yield* journal.finish(attempt, "failed", "Recovery did not capture an active execution")
            yield* journal.forget(attempt)
            return undefined
          }
          return { attempt, watermark, settled: captured.settled }
        })),
        (captured) => Effect.gen(function* () {
          if (!captured) return false
          yield* captured.settled
          const boundary = yield* inbox.serialized(input.sessionID, Effect.gen(function* () {
            if (captured.attempt.record.phase !== "held") return undefined
            const [settled] = yield* store.messages({ sessionID: input.sessionID, order: "asc", type: "idle", limit: 1,
              ...(captured.watermark ? { cursor: { id: captured.watermark.id, direction: "next" as const } } : {}) })
            if (settled?.type !== "idle" || settled.outcome !== "interrupted") {
              yield* journal.finish(captured.attempt, "settled", "Captured execution settled without interruption")
              return undefined
            }
            yield* journal.boundary(captured.attempt, settled.id)
            return settled.id
          }))
          if (!boundary) return false
          const exit = yield* Effect.exit(callback(boundary))
          yield* resumeRecovery(captured.attempt)
          if (Exit.isFailure(exit)) return yield* Effect.failCause(exit.cause)
          return captured.attempt.record.phase === "committed"
        }),
        (captured, exit) => captured ? captured.settled.pipe(Effect.andThen(settleRecovery(captured.attempt, Exit.isFailure(exit)
          ? "Recovery failed: " + Cause.pretty(exit.cause) : "Recovery declined without an admitted continuation"))) : Effect.void,
      ),
      closeRecovery: (owner) => Effect.forEach(
        journal.all().filter((attempt) => attempt.record.pluginID === owner.pluginID && attempt.record.lifetime === owner.lifetime),
        (attempt) => settleRecovery(attempt, "Recovery abandoned by plugin disposal"), { discard: true }),
      recovery: (sessionID, generation) => reconcile.pipe(Effect.andThen(journal.wait(sessionID, generation))),
      recoveryAdmission: (sessionID, boundaryID, owner) => Effect.sync(() => {
        const attempt = journal.get(sessionID)
        if (!attempt || attempt.record.boundaryID !== boundaryID || attempt.record.pluginID !== owner.pluginID || attempt.record.lifetime !== owner.lifetime) return undefined
        const prompts = attempt.record.generation === null ? undefined : generationPrompts.get(attempt.record.generation)
        return {
          check: Effect.gen(function* () {
            const info = yield* jobs.get(sessionID)
            return attempt.record.phase === "held" && (attempt.record.generation === null || (info?.status === "running" && info.generation === attempt.record.generation))
          }),
          commit: () => journal.commit(attempt),
          signal: journal.committed(attempt),
          ...(prompts === undefined ? {} : { priorPrompts: new Set(prompts) }),
        }
      }),
    })
  }),
)

/** Publishes the terminal event with the settlement's atomic commit. */
function publishTerminal(
  bus: Bus.Interface,
  sessionID: SessionSchema.ID,
  outcome: Exclude<ReturnType<typeof terminal>, { readonly type: "interrupted" }> | { readonly type: "interrupted"; readonly reason: "user" },
  commit: (seq: number) => Effect.Effect<void>,
) {
  if (outcome.type === "succeeded") return bus.publish(SessionEvent.Execution.Succeeded, { sessionID }, { commit })
  if (outcome.type === "interrupted") {
    return bus.publish(SessionEvent.Execution.Interrupted, { sessionID, reason: outcome.reason }, { commit })
  }
  return bus.publish(SessionEvent.Execution.Failed, { sessionID, error: outcome.error }, { commit })
}

export const node = makeGlobalNode({
  service: Service,
  layer,
  deps: [SessionStore.node, Instance.node, Bus.node, Database.node, Job.node, SessionInbox.node, KV.node],
})

/** Low-level compatibility layer for callers that only need durable Session recording. */
export const noop = Service.of({
    active: Effect.succeed(new Set()),
    isActive: () => Effect.succeed(false),
    resume: () => Effect.void,
    wake: () => Effect.void,
    poke: () => Effect.void,
    silenceIdle: () => Effect.succeed(false),
    periodStartSeq: () => Effect.succeed(undefined),
    bindJob: () => Effect.void,
    bindPrompt: () => Effect.void,
    releaseGeneration: () => Effect.void,
    interrupt: () => Effect.succeed(false),
    awaitIdle: () => Effect.void,
    recover: () => Effect.succeed(false),
    closeRecovery: () => Effect.void,
    recovery: () => Effect.succeed(undefined),
    recoveryAdmission: () => Effect.succeed(undefined),
})
export const noopLayer = Layer.succeed(Service, noop)
