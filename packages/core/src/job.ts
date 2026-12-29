export * as Job from "./job.js"

import { and, asc, eq, or } from "drizzle-orm"
import {
  Array,
  Cause,
  Clock,
  Context,
  Deferred,
  Effect,
  Exit,
  Layer,
  Option,
  Ref,
  Schema,
  Scope,
  SynchronizedRef,
} from "effect"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { Event } from "@opencode/schema/job"
import type { Info as JobInfo, Progress } from "@opencode/schema/job"
import { Bus } from "./bus.js"
import { Database } from "./database/database.js"
import { JobList } from "./job/list.js"
import { type Recovery, RecoverySchema } from "./job/recovery.js"
import { JobTable } from "./job/sql.js"
import { SessionMessage } from "./session/message.js"
import { SessionSchema } from "./session/schema.js"
import * as SubagentCompletionGroup from "./session/subagent-completion-group.js"

export type { Recovery }

/** A session-wide background request releases the outer blocker; its nested waits keep their own deadlines. */
export const BlockingParent = Context.Reference<string | undefined>("@opencode/Job/BlockingParent", {
  defaultValue: () => undefined,
})

const Background = Schema.Struct({
  id: Schema.String,
  notificationID: SessionMessage.ID,
  recovery: RecoverySchema,
  status: Schema.Literals(["running", "completed", "error", "cancelled"]),
  output: Schema.optionalKey(Schema.String),
  error: Schema.optionalKey(Schema.String),
})

export type Background = typeof Background.Type
export type Status = Background["status"]

export type SubagentReportState =
  // The plugin Job owns completion. Release only the hold observed for this generation.
  | { readonly mode: "foreground"; readonly releaseHold?: Effect.Effect<void> }
  | {
      readonly mode: "background"
      readonly notificationID: SessionMessage.ID
      readonly recovery: Extract<Recovery, { kind: "subagent" }>
      readonly startedAt: number
    }
  | { readonly mode: "none" }

export type SubagentOutboxReport = {
  readonly notificationID: SessionMessage.ID
  readonly recovery: Extract<Recovery, { kind: "subagent" }>
  readonly status: Exclude<Status, "running">
  readonly output?: string
  readonly error?: string
  readonly startedAt?: number
}

const decodeBackground = Schema.decodeUnknownResult(Background)
const decodeRecovery = Schema.decodeUnknownOption(RecoverySchema)
const isManagedShell = (recovery: Recovery | undefined): recovery is Extract<Recovery, { kind: "shell" }> =>
  recovery?.kind === "shell" && recovery.managed === true
const safeManagedShellLabel = (label: string) => label.trim() || "background shell"
const COMPLETED_LIMIT = 25

export type Info = {
  id: string
  generation: string
  type: string
  title?: string
  status: Status
  started_at: number
  completed_at?: number
  output?: string
  error?: string
  progress?: Progress
  metadata?: Record<string, unknown>
  notificationID?: SessionMessage.ID
  /** Cancelled with `quiet`: the caller reported the cancel itself, so no completion notice follows. */
  quiet?: true
}

type Active = {
  info: Info
  done: Deferred.Deferred<Info>
  backgrounded: Deferred.Deferred<Info>
  /** Resolves when the completion notification is acknowledged, cancelled, or its entry disappears. */
  acknowledged: Deferred.Deferred<void>
  /** While held, a settling run waits here across idle turns so a held subagent job stays running. */
  held?: Deferred.Deferred<void>
  /** Present only for a restart-rehydrated managed shell until a plugin claims it via ctx.shell.track. */
  claimed?: Deferred.Deferred<void>
  scope: Scope.Closeable
  generation: number
  blockingSessions: Map<SessionSchema.ID, number>
  isBackgrounded: boolean
  settling: boolean
  consumed: boolean
  reported: boolean
  cancelledByCaller: boolean
  recovery?: Recovery
  cancel?: Effect.Effect<void>
}

type State = {
  jobs: SynchronizedRef.SynchronizedRef<Map<string, Active>>
  generations: Ref.Ref<number>
  scope: Scope.Scope
}

type FinishResult = {
  info?: Info
  done?: Deferred.Deferred<Info>
  cancel?: Effect.Effect<void>
  acknowledged?: Deferred.Deferred<void>
  held?: Deferred.Deferred<void>
  scope?: Scope.Closeable
  generation?: Scope.Closeable
  listed?: JobInfo
  cancelled?: boolean
}

type BackgroundResult = {
  info?: Info
  backgrounded?: Deferred.Deferred<Info>
}

type RehydrateResult = { info: Info } | { info: Info; job: Active }

export type UnacknowledgedBackground = {
  readonly id: string
  readonly recovery: Recovery
}

type BlockWait = {
  done: Deferred.Deferred<Info>
  backgrounded: Deferred.Deferred<Info>
  generation: Scope.Closeable
}

type BlockStart =
  | { type: "missing" }
  | { type: "finished"; info: Info; generation: Scope.Closeable }
  | { type: "backgrounded"; info: Info }
  | { type: "wait"; wait: BlockWait }

export type StartInput = {
  id: string
  generation?: string
  durable?: boolean
  accept?: (info: Info) => Effect.Effect<void>
  type: string
  title?: string
  metadata?: Record<string, unknown>
  recovery?: Recovery
  notificationID?: SessionMessage.ID
  background?: boolean
  /** Start already idle-held across turns, as a deferred subagent report. */
  held?: boolean
  run: Effect.Effect<string, unknown>
  // Runs when the job is cancelled (`cancel`, `cancelSession`), before its work is interrupted. Teardown, such as
  // a server shutdown, interrupts the work without it.
  cancel?: Effect.Effect<void>
}

/** Restores a durable background row into the live registry without writing it again. */
export type RehydrateInput = StartInput & {
  readonly recovery: Recovery
  readonly notificationID: SessionMessage.ID
  readonly background: true
  /** The restored job is idle held work and waits for its hold to clear. */
  readonly held?: boolean
}

export type WaitInput = {
  id: string
  generation?: string
  timeout?: number
}

export type WaitResult = {
  info?: Info
  timedOut: boolean
}

export type BlockInput = {
  id: string
  sessionID: SessionSchema.ID
}

export type BlockResult = { type: "finished"; info: Info } | { type: "backgrounded"; info: Info }

export type BackgroundAllInput = {
  sessionID: SessionSchema.ID
  type?: string
}

export interface Interface {
  readonly updateCompletionSnapshot: (
    notificationID: SessionMessage.ID,
    recovery: Extract<Recovery, { kind: "subagent" }>,
  ) => Effect.Effect<void>
  readonly completionMember: (
    parent: SessionSchema.ID,
    child: SessionSchema.ID,
    run?: string,
  ) => Effect.Effect<SubagentCompletionGroup.Reference | undefined>
  readonly finishCompletionMember: (
    parent: SessionSchema.ID,
    member: SubagentCompletionGroup.Reference,
    failed: boolean,
  ) => Effect.Effect<boolean>
  readonly get: (id: string) => Effect.Effect<Info | undefined>
  /** Record generic live progress for a running job and publish its updated listing when changed. */
  readonly progress: (id: string, progress: Progress) => Effect.Effect<Info | undefined>
  readonly start: (input: StartInput) => Effect.Effect<Info>
  readonly wait: (input: WaitInput) => Effect.Effect<WaitResult>
  readonly block: (input: BlockInput) => Effect.Effect<BlockResult | undefined>
  readonly background: (id: string) => Effect.Effect<Info | undefined>
  readonly backgroundAll: (input: BackgroundAllInput) => Effect.Effect<Info[]>
  /** With `quiet`, no completion notice follows and the job's outbox row is removed. */
  readonly cancel: (
    id: string,
    options?: { readonly quiet?: boolean } | string,
    execution?: { readonly execution?: "already-interrupted" },
  ) => Effect.Effect<Info | undefined>
  /** With `quiet`, like a quiet `cancel` for each job: none of them sends a notice. */
  readonly cancelSession: (sessionID: SessionSchema.ID, options?: { readonly quiet?: boolean }) => Effect.Effect<Info[]>
  readonly pendingBackground: Effect.Effect<readonly Background[]>
  readonly runningBackground: Effect.Effect<readonly Recovery[]>
  /** Backgrounded jobs whose completion notification has not been acknowledged yet. */
  readonly unacknowledgedBackground: Effect.Effect<readonly UnacknowledgedBackground[]>
  readonly backgroundJobs: Effect.Effect<readonly JobList.Item[]>
  /** Resolves when this job's notification is acknowledged or its entry is cancelled/removed. */
  readonly acknowledged: (id: string) => Effect.Effect<Deferred.Deferred<void> | undefined>
  /** Marks a live running job held across an idle period, keeping its status running until acknowledged/cancelled. */
  readonly hold: (id: string, afterSeq?: number) => Effect.Effect<void>
  /** The saved report cursor of a live subagent job, preserved across restart resume. */
  readonly subagentAfterSeq: (id: string) => Effect.Effect<number | undefined>
  /** Waits while a live job is held. Returns immediately when the job is not held. */
  readonly awaitHeld: (id: string) => Effect.Effect<void>
  /** Captures a pending hold so its owner can wait outside the admission lock. */
  readonly pendingHold: (id: string, generation: string) => Effect.Effect<Effect.Effect<void> | undefined>
  /** Releases a held job without acknowledging its notification. */
  readonly unhold: (id: string) => Effect.Effect<void>
  /** Restores a durable background row into the live registry, preserving its notification id and generation. */
  readonly rehydrate: (input: RehydrateInput) => Effect.Effect<Info>
  /** Registers a listener for quiet or teardown cancellations; returns an unsubscribe effect. */
  readonly onSettled: (listener: (info: Info) => Effect.Effect<void>) => Effect.Effect<Effect.Effect<void>>
  readonly completeBackground: (notificationID: SessionMessage.ID) => Effect.Effect<void>
  /** Whether an explicit caller cancellation stopped this job (not shutdown teardown). */
  /** Whether cancellation must also interrupt the child execution. */
  readonly isCancelled: (id: string) => Effect.Effect<boolean>
  readonly currentGeneration: (
    id: string,
    runGeneration?: string,
  ) => Effect.Effect<{ readonly generation: number; readonly running: boolean; readonly unreportedAfterSeq?: number } | undefined>
  /** Forget a job's cursor once a report durably owns its remaining answers. */
  readonly retireSubagentCursor: (id: string, generation: number) => Effect.Effect<void>
  readonly prepareSubagentReport: (
    id: string,
    boundGeneration?: number,
    creationTickCancelled?: boolean,
    handoffGeneration?: string,
  ) => Effect.Effect<SubagentReportState>
  readonly recordSubagentReport: (report: SubagentOutboxReport) => Effect.Effect<void>
  readonly deleteBackgroundRow: (notificationID: SessionMessage.ID) => Effect.Effect<void>
  readonly trackManagedShell: (input: {
    readonly id: string
    readonly sessionID: SessionSchema.ID
    readonly label: string
    readonly cancel: Effect.Effect<void>
  }) => Effect.Effect<void, Error>
  readonly rehydrateManagedShell: (input: {
    readonly id: string
    readonly sessionID: SessionSchema.ID
    readonly label: string
    readonly notificationID: SessionMessage.ID
    readonly cancel: Effect.Effect<void>
  }) => Effect.Effect<{ readonly generation: string; readonly claimed: Deferred.Deferred<void> } | undefined>
  readonly cancelUnclaimedManagedShell: (id: string, generation: string) => Effect.Effect<boolean>
  readonly releaseManagedShell: (id: string) => Effect.Effect<void>
  readonly cancelManagedShells: (sessionID: SessionSchema.ID) => Effect.Effect<void>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/Job") {}

function cloneProgress(progress: Progress): Progress {
  return {
    ...progress,
    ...(progress.previews ? { previews: [...progress.previews] } : {}),
  }
}

function progressEqual(a: Progress | undefined, b: Progress | undefined): boolean {
  if (a === b) return true
  if (!a || !b) return false
  if (
    a.progress !== b.progress ||
    a.total !== b.total ||
    a.message !== b.message ||
    a.phase !== b.phase ||
    a.etaSeconds !== b.etaSeconds
  )
    return false
  const pa = a.previews ?? []
  const pb = b.previews ?? []
  return pa.length === pb.length && pa.every((value, index) => value === pb[index])
}

function snapshot(job: Active): Info {
  return {
    ...job.info,
    ...(job.info.progress ? { progress: cloneProgress(job.info.progress) } : {}),
    ...(job.info.metadata ? { metadata: { ...job.info.metadata } } : {}),
  }
}

function ownerSessionID(recovery: Recovery): SessionSchema.ID {
  return recovery.kind === "subagent" ? recovery.parentSessionID : recovery.sessionID
}

function recoveryTitle(job: Active, recovery: Recovery): string | null {
  if (job.info.title !== undefined) return job.info.title
  if (recovery.kind === "shell") return recovery.command
  if (recovery.kind === "subagent") return recovery.description
  if (recovery.kind === "codemode") return "Code Mode script"
  return recovery.path
}

function matchesSession(job: Active, sessionID: SessionSchema.ID) {
  if (job.info.metadata?.sessionID === sessionID) return true
  if (job.blockingSessions.has(sessionID)) return true
  if (!job.recovery) return false
  if (job.recovery.kind === "subagent")
    return job.recovery.parentSessionID === sessionID || job.recovery.childSessionID === sessionID
  return job.recovery.sessionID === sessionID
}

function errorText(cause: Cause.Cause<unknown>) {
  const render = (error: Error): string => {
    const message = error.message || error.name || "Unknown error"
    if (!(error.cause instanceof Error)) return message
    const detail = render(error.cause)
    return detail === message || detail.startsWith(`${message}\n`) ? detail : `${message}\nCaused by: ${detail}`
  }
  return Cause.prettyErrors(cause).map(render).join("\n") || "Unknown error"
}

function incrementSession(input: Map<SessionSchema.ID, number>, sessionID: SessionSchema.ID) {
  return new Map(input).set(sessionID, (input.get(sessionID) ?? 0) + 1)
}

function decrementSession(input: Map<SessionSchema.ID, number>, sessionID: SessionSchema.ID) {
  const count = input.get(sessionID)
  if (count === undefined) return input
  const next = new Map(input)
  if (count <= 1) next.delete(sessionID)
  else next.set(sessionID, count - 1)
  return next
}

/**
 * Makes one scoped, process-local registry backed by the durable SQLite `job` table for
 * backgrounded work until its completion notification is admitted.
 */
export const make = Effect.gen(function* () {
  const db = (yield* Database.Service).db
  const completionGroups = SubagentCompletionGroup.make(db)
  const state: State = {
    jobs: yield* SynchronizedRef.make(new Map()),
    generations: yield* Ref.make(0),
    scope: yield* Scope.Scope,
  }
  const bus = Option.getOrUndefined(yield* Effect.serviceOption(Bus.Service))
  const settledListeners = new Set<(info: Info) => Effect.Effect<void>>()
  const notifySettled = (info: Info) =>
    Effect.forEach(
      [...settledListeners],
      (listener) =>
        listener(info).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.failCause(cause)
              : Effect.logWarning("Job settled listener failed", { id: info.id, cause }).pipe(Effect.asVoid),
          ),
        ),
      { discard: true },
    )

  // Clients follow listed jobs through this instead of polling the list.
  const updated = (listed: JobInfo | undefined) =>
    bus && listed ? bus.publish(Event.Updated, { info: listed }).pipe(Effect.asVoid) : Effect.void
  const listed = (info: Info, recovery: Recovery | undefined) => (recovery ? JobList.item(info, recovery) : undefined)

  const consume = (id: string, generation: Scope.Closeable) =>
    SynchronizedRef.update(state.jobs, (jobs) => {
      const job = jobs.get(id)
      if (!job || job.scope !== generation || job.info.status === "running" || job.consumed) return jobs
      const next = new Map(jobs)
      // Order history by first consumption, not by start time or subsequent reads.
      next.delete(id)
      next.set(id, { ...job, consumed: true })
      const completed = [...next].filter(([, job]) => job.consumed && !job.info.notificationID)
      for (const [id] of completed.slice(0, -COMPLETED_LIMIT)) next.delete(id)
      return next
    })

  // Pure SQL: `recordSubagentReport` runs it inside Bus.publish's commit callback. Every column is required so the
  // conflict update never silently skips one.
  const upsertBackground = (values: typeof JobTable.$inferSelect) =>
    db
      .insert(JobTable)
      .values(values)
      .onConflictDoUpdate({
        target: JobTable.notification_id,
        set: {
          status: values.status,
          output: values.output,
          error: values.error,
          recovery: values.recovery,
          time_updated: values.time_updated,
        },
      })
      .run()
      .pipe(Effect.orDie)

  const persistBackground = Effect.fnUntraced(function* (job: Active) {
    if (!job.recovery || !job.info.notificationID) return
    const now = yield* Clock.currentTimeMillis
    yield* upsertBackground({
      notification_id: job.info.notificationID,
      id: job.info.id,
      session_id: ownerSessionID(job.recovery),
      child_session_id: job.recovery.kind === "subagent" ? job.recovery.childSessionID : null,
      kind: job.recovery.kind,
      title: recoveryTitle(job, job.recovery),
      status: job.info.status,
      output: job.info.output ?? null,
      error: job.info.error ?? null,
      recovery: job.recovery,
      time_created: job.info.started_at,
      time_updated: now,
    })
  })

  const settle = Effect.fnUntraced(function* (id: string, active: Active, exit: Exit.Exit<string, unknown>) {
    // A held job's successful run stays open across idle turns. Wait for the hold to clear (report
    // acknowledged or cancellation) before this generation can settle or mark the job completed.
    if (Exit.isSuccess(exit)) {
      const held = yield* SynchronizedRef.get(state.jobs).pipe(
        Effect.map((jobs) => {
          const job = jobs.get(id)
          return job?.scope === active.scope ? job.held : active.held
        }),
      )
      if (held) yield* Deferred.await(held)
    }
    const completed_at = yield* Clock.currentTimeMillis
    const status: Exclude<Status, "running"> = Exit.isSuccess(exit)
      ? "completed"
      : Cause.hasInterruptsOnly(exit.cause)
        ? "cancelled"
        : "error"
    const output = Exit.isSuccess(exit) ? exit.value : undefined
    const error = Exit.isFailure(exit) ? errorText(exit.cause) : undefined
    const terminal = (job: Active): Active => ({
      ...job,
      blockingSessions: new Map<SessionSchema.ID, number>(),
      info: {
        ...job.info,
        status,
        completed_at,
        ...(output !== undefined ? { output } : {}),
        ...(error !== undefined ? { error } : {}),
      },
    })
    const result = yield* SynchronizedRef.modifyEffect(
      state.jobs,
      Effect.fnUntraced(function* (jobs): Effect.fn.Return<readonly [FinishResult, Map<string, Active>]> {
        const job = jobs.get(id)
        // Teardown (this registry closing) is not a terminal outcome: leave the job and its durable row running for
        // the next server. The scope's own finalizer interrupts its observers. A cancel has already settled the job
        // as cancelled before interrupting its work.
        if (status === "cancelled" && active.scope.state._tag === "Closed") return [{}, jobs]
        // A newer generation may already have replaced this one in the registry. Its waiters still
        // need their deferred resolved and its scope closed, so never drop the settlement on the floor.
        if (!job || job.scope !== active.scope) {
          return [{ info: snapshot(terminal(active)), done: active.done, scope: active.scope }, jobs]
        }
        if (job.info.status !== "running") return [{ info: snapshot(job) }, jobs]
        const next = terminal(job)
        if (job.consumed) {
          if (job.recovery?.kind === "subagent" && job.recovery.pluginID !== undefined)
            return [{ info: snapshot(next), done: job.done, scope: job.scope }, new Map(jobs).set(id, next)]
          const remaining = new Map(jobs)
          remaining.delete(id)
          return [{ info: snapshot(next), done: job.done, scope: job.scope }, remaining]
        }
        // A consumed job's notification row is gone; persisting here would resurrect it.
        // A settling generation's row belongs to the settlement commit; leaving it alone keeps
        // conflict-retained markers and late settlements consistent.
        if (status !== "cancelled" && !job.settling && !job.consumed) yield* persistBackground(next)
        return [{ info: snapshot(next), done: job.done, scope: job.scope }, new Map(jobs).set(id, next)]
      }),
    )
    if (result.info && result.done) yield* Deferred.succeed(result.done, result.info)
    if (result.done && result.info) yield* updated(listed(result.info, active.recovery))
    if (result.scope) {
      yield* Scope.close(result.scope, Exit.void).pipe(Effect.forkIn(state.scope, { startImmediately: true }))
    }
    return result.info
  })

  const get: Interface["get"] = Effect.fn("Job.get")(function* (id) {
    const job = (yield* SynchronizedRef.get(state.jobs)).get(id)
    if (!job) return undefined
    return snapshot(job)
  })

  const progress: Interface["progress"] = Effect.fnUntraced(function* (id, nextProgress) {
    const clean = cloneProgress(nextProgress)
    const result = yield* SynchronizedRef.modify(
      state.jobs,
      (
        jobs,
      ): readonly [
        { readonly info: Info; readonly recovery?: Recovery; readonly changed: boolean } | undefined,
        Map<string, Active>,
      ] => {
        const job = jobs.get(id)
        if (!job || job.info.status !== "running") return [undefined, jobs]
        if (progressEqual(job.info.progress, clean)) return [{ info: snapshot(job), changed: false }, jobs]
        const next = { ...job, info: { ...job.info, progress: clean } }
        return [{ info: snapshot(next), recovery: job.recovery, changed: true }, new Map(jobs).set(id, next)]
      },
    )
    if (result?.changed) yield* updated(listed(result.info, result.recovery))
    return result?.info
  })

  const makeActive = Effect.fnUntraced(function* (input: {
    readonly id: string
    readonly generation?: string
    readonly durable?: boolean
    readonly type: string
    readonly title?: string
    readonly metadata?: Record<string, unknown>
    readonly recovery?: Recovery
    readonly notificationID?: SessionMessage.ID
    readonly background?: boolean
    readonly held?: boolean
    readonly claimed?: Deferred.Deferred<void>
    readonly started_at: number
    readonly cancel?: Effect.Effect<void>
  }) {
    const done = yield* Deferred.make<Info>()
    const backgrounded = yield* Deferred.make<Info>()
    const scope = yield* Scope.fork(state.scope, "parallel")
    // Closing the registry interrupts the work without settling it; interrupt its observers too.
    yield* Scope.addFinalizer(scope, Deferred.interrupt(done))
    const notificationID =
      input.notificationID ??
      ((input.durable || input.background) && input.recovery ? SessionMessage.ID.create() : undefined)
    const held = input.held ? yield* Deferred.make<void>() : undefined
    const job: Active = {
      info: {
        id: input.id,
        generation: input.generation ?? crypto.randomUUID(),
        type: input.type,
        title: input.title,
        status: "running",
        started_at: input.started_at,
        metadata: input.metadata,
        ...(notificationID ? { notificationID } : {}),
      },
      done,
      backgrounded,
      acknowledged: yield* Deferred.make<void>(),
      ...(held ? { held } : {}),
      ...(input.claimed ? { claimed: input.claimed } : {}),
      scope,
      generation: yield* Ref.updateAndGet(state.generations, (generation) => generation + 1),
      blockingSessions: new Map<SessionSchema.ID, number>(),
      isBackgrounded: input.background === true,
      settling: false,
      consumed: false,
      reported: false,
      cancelledByCaller: false,
      recovery: input.recovery,
      cancel: input.cancel,
    }
    return job
  })

  const forkRun = (job: Active, run: Effect.Effect<string, unknown>) =>
    run.pipe(
      Effect.exit,
      Effect.flatMap((exit) => settle(job.info.id, job, exit)),
      Effect.asVoid,
      Effect.forkIn(job.scope, { startImmediately: true }),
    )

  const create = Effect.fnUntraced(function* (input: {
    readonly id: string
    readonly generation?: string
    readonly durable?: boolean
    readonly accept?: (info: Info) => Effect.Effect<void>
    readonly type: string
    readonly title?: string
    readonly metadata?: Record<string, unknown>
    readonly recovery?: Recovery
    readonly notificationID?: SessionMessage.ID
    readonly background?: boolean
    readonly held?: boolean
    readonly started_at: number
    readonly persist: boolean
    readonly run: Effect.Effect<string, unknown>
    readonly cancel?: Effect.Effect<void>
  }) {
    const result = yield* SynchronizedRef.modifyEffect(
      state.jobs,
      Effect.fnUntraced(function* (jobs): Effect.fn.Return<readonly [RehydrateResult, Map<string, Active>]> {
        const existing = jobs.get(input.id)
        // A settling generation is already reporting; new work starts a fresh generation.
        if (existing?.info.status === "running" && !existing.settling) {
          return [{ info: snapshot(existing) }, jobs]
        }
        const job = yield* makeActive(input)
        const notificationID = job.info.notificationID
        // Background work becomes durable before its run is forked, so no drain can observe
        // an unmarked period.
        if (input.persist && (job.isBackgrounded || input.durable)) {
          if (notificationID && input.recovery?.kind === "subagent" && input.recovery.completion !== "none") {
            yield* db
              .transaction(
                () =>
                  Effect.gen(function* () {
                    const recovery = input.recovery
                    if (!recovery || recovery.kind !== "subagent" || recovery.completion === "none") {
                      yield* persistBackground(job)
                      return
                    }
                    const member =
                      recovery.completionMember ??
                      (yield* completionGroups.register(
                        recovery.parentSessionID,
                        recovery.childSessionID,
                        recovery.completionGroup,
                        notificationID,
                      ))
                    if (member)
                      job.recovery = {
                        ...recovery,
                        completionMember: { name: member.name, order: member.order, run: member.run },
                      }
                    yield* persistBackground(job)
                  }),
                { behavior: "immediate" },
              )
              .pipe(Effect.orDie)
          } else yield* persistBackground(job)
        }
        if (input.accept !== undefined) yield* input.accept(snapshot(job))
        return [{ info: snapshot(job), job }, new Map(jobs).set(input.id, job)]
      }),
    )
    if ("job" in result && result.job.isBackgrounded) yield* updated(listed(result.info, result.job.recovery))
    if ("job" in result) yield* forkRun(result.job, input.run)
    return result.info
  })

  const start: Interface["start"] = Effect.fnUntraced(function* (input) {
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const started_at = yield* Clock.currentTimeMillis
        return yield* create({ ...input, started_at, persist: true, run: restore(input.run) })
      }),
    )
  })

  const wait: Interface["wait"] = Effect.fn("Job.wait")(function* (input) {
    const job = (yield* SynchronizedRef.get(state.jobs)).get(input.id)
    if (!job) return { timedOut: false }
    if (input.generation !== undefined && job.info.generation !== input.generation) return { timedOut: false }
    return yield* Effect.gen(function* (): Effect.fn.Return<WaitResult> {
      if (job.info.status !== "running") return { info: snapshot(job), timedOut: false }
      if (input.timeout === undefined) return { info: yield* Deferred.await(job.done), timedOut: false }
      if (input.timeout <= 0) return { info: snapshot(job), timedOut: true }
      const info = yield* Deferred.await(job.done).pipe(Effect.timeoutOption(input.timeout))
      if (info._tag === "Some") return { info: info.value, timedOut: false }
      return { info: snapshot(job), timedOut: true }
    }).pipe(
      // Recoverable wait -> background is a supported handoff, even after failure.
      Effect.tap((result) =>
        result.info?.status === "running" || job.recovery ? Effect.void : consume(input.id, job.scope),
      ),
      // A quietly cancelled job is gone, as if it had been acknowledged: its caller reported it, so no one else does.
      Effect.map((result) => (result.info?.quiet ? { timedOut: false } : result)),
    )
  })

  const removeBlock = Effect.fnUntraced(function* (input: BlockInput, generation: Scope.Closeable) {
    yield* SynchronizedRef.update(state.jobs, (jobs) => {
      const job = jobs.get(input.id)
      if (!job || job.scope !== generation || job.info.status !== "running" || job.isBackgrounded) return jobs
      return new Map(jobs).set(input.id, {
        ...job,
        blockingSessions: decrementSession(job.blockingSessions, input.sessionID),
      })
    })
  })

  const block: Interface["block"] = Effect.fnUntraced(function* (input) {
    const parent = yield* BlockingParent
    const tracksSession = parent === undefined || parent === input.id
    const result = yield* SynchronizedRef.modify(state.jobs, (jobs): readonly [BlockStart, Map<string, Active>] => {
      const job = jobs.get(input.id)
      if (!job) return [{ type: "missing" }, jobs]
      if (job.info.status !== "running") return [{ type: "finished", info: snapshot(job), generation: job.scope }, jobs]
      if (job.isBackgrounded) return [{ type: "backgrounded", info: snapshot(job) }, jobs]
      return [
        { type: "wait", wait: { done: job.done, backgrounded: job.backgrounded, generation: job.scope } },
        tracksSession
          ? new Map(jobs).set(input.id, {
              ...job,
              blockingSessions: incrementSession(job.blockingSessions, input.sessionID),
            })
          : jobs,
      ]
    })
    if (result.type === "missing") return undefined
    if (result.type === "finished") {
      yield* consume(input.id, result.generation)
      return { type: "finished", info: result.info }
    }
    if (result.type === "backgrounded") return { type: "backgrounded", info: result.info }
    return yield* Effect.raceFirst(
      Deferred.await(result.wait.done).pipe(Effect.map((info) => ({ type: "finished" as const, info }))),
      Deferred.await(result.wait.backgrounded).pipe(Effect.map((info) => ({ type: "backgrounded" as const, info }))),
    ).pipe(
      Effect.tap((outcome) => (outcome.type === "finished" ? consume(input.id, result.wait.generation) : Effect.void)),
      Effect.ensuring(tracksSession ? removeBlock(input, result.wait.generation) : Effect.void),
    )
  })

  const markBackground = Effect.fnUntraced(function* (job: Active) {
    const next = {
      ...job,
      isBackgrounded: true,
      blockingSessions: new Map<SessionSchema.ID, number>(),
      info: {
        ...job.info,
        ...(job.recovery ? { notificationID: job.info.notificationID ?? SessionMessage.ID.create() } : {}),
      },
    }
    yield* persistBackground(next)
    return next
  })

  const background: Interface["background"] = Effect.fn("Job.background")(function* (id) {
    let moved: JobInfo | undefined
    const result = yield* SynchronizedRef.modifyEffect(
      state.jobs,
      Effect.fnUntraced(function* (jobs): Effect.fn.Return<readonly [BackgroundResult, Map<string, Active>]> {
        const job = jobs.get(id)
        if (job?.consumed && job.recovery?.kind === "subagent" && job.recovery.pluginID !== undefined) return [{}, jobs]
        // Recoverable work may finish before the caller backgrounds it.
        if (!job || (job.info.status !== "running" && !job.recovery)) return [{}, jobs]
        if (job.isBackgrounded) return [{ info: snapshot(job) }, jobs]
        const next = yield* markBackground(job)
        moved = listed(next.info, next.recovery)
        return [{ info: snapshot(next), backgrounded: job.backgrounded }, new Map(jobs).set(id, next)]
      }),
    )
    if (result.info && result.backgrounded) yield* Deferred.succeed(result.backgrounded, result.info)
    yield* updated(moved)
    return result.info
  })

  const backgroundAll: Interface["backgroundAll"] = Effect.fn("Job.backgroundAll")(function* (input) {
    const moved: (JobInfo | undefined)[] = []
    const result = yield* SynchronizedRef.modifyEffect(
      state.jobs,
      Effect.fnUntraced(function* (jobs): Effect.fn.Return<
        readonly [Required<BackgroundResult>[], Map<string, Active>]
      > {
        const results: Required<BackgroundResult>[] = []
        const next = new Map(jobs)
        for (const [id, job] of jobs) {
          if (job.info.status !== "running") continue
          if (job.isBackgrounded) continue
          if (input.type !== undefined && job.info.type !== input.type) continue
          if (!job.blockingSessions.has(input.sessionID)) continue
          const updated = yield* markBackground(job)
          results.push({ info: snapshot(updated), backgrounded: job.backgrounded })
          moved.push(listed(updated.info, updated.recovery))
          next.set(id, updated)
        }
        return [results, next]
      }),
    )
    yield* Effect.forEach(result, (item) => Deferred.succeed(item.backgrounded, item.info), { discard: true })
    yield* Effect.forEach(moved, updated, { discard: true })
    return result.map((item) => item.info)
  })

  // "caller" saves a cancelled outbox row for its notice, "quiet" leaves no row and no entry because the caller
  // reports the cancel itself, and "teardown" (cancelSession) only stops the work.
  // Uninterruptible: once the entry says cancelled, the rest must run, or waiters hang and the work keeps going.
  const cancelInternal = Effect.fnUntraced(function* (
    id: string,
    mode: "caller" | "quiet" | "teardown",
    generation?: string,
    execution?: "already-interrupted",
    guard?: { readonly onlyManaged?: boolean; readonly onlyIfUnclaimed?: boolean },
  ) {
    const completed_at = yield* Clock.currentTimeMillis
    const result = yield* SynchronizedRef.modifyEffect(
      state.jobs,
      Effect.fnUntraced(function* (jobs): Effect.fn.Return<readonly [FinishResult, Map<string, Active>]> {
        const job = jobs.get(id)
        if (!job) return [{}, jobs]
        if (generation !== undefined && job.info.generation !== generation) return [{}, jobs]
        if (guard?.onlyManaged && !isManagedShell(job.recovery)) return [{}, jobs]
        if (guard?.onlyIfUnclaimed && (!job.claimed || Deferred.isDoneUnsafe(job.claimed))) return [{}, jobs]
        if (job.info.status !== "running") return [{ info: snapshot(job), generation: job.scope }, jobs]
        const quiet = mode === "quiet" || isManagedShell(job.recovery)
        // Settling work is already reporting its outcome, so a quiet cancel can't keep it from notifying.
        if (quiet && job.settling) return [{ info: snapshot(job) }, jobs]
        const next = {
          ...job,
          blockingSessions: new Map<SessionSchema.ID, number>(),
          cancelledByCaller: mode !== "teardown" && execution !== "already-interrupted",
          info: {
            ...job.info,
            status: "cancelled" as const,
            completed_at,
            ...(quiet ? { quiet: true as const } : {}),
          },
        }
        // Settling work owns its outbox row: the settlement commit writes or deletes it.
        if (quiet && job.info.notificationID) yield* deleteBackgroundRow(job.info.notificationID)
        else if (mode === "caller" && !job.settling) yield* persistBackground(next)
        return [
          {
            info: snapshot(next),
            done: job.done,
            scope: job.scope,
            generation: job.scope,
            cancel: job.cancel,
            acknowledged: job.acknowledged,
            held: job.held,
            listed: listed(next.info, job.recovery),
            cancelled: true,
          },
          new Map(jobs).set(id, next),
        ]
      }),
    )
    // A failing hook must not keep the job from settling.
    if (result.cancel) yield* Effect.ignoreCause(result.cancel)
    if (result.info && result.done) yield* Deferred.succeed(result.done, result.info)
    if (result.done) yield* updated(result.listed)
    if (result.scope) yield* Scope.close(result.scope, Exit.void)
    if (result.generation) yield* consume(id, result.generation)
    // Resolve acknowledgement only after closing the scope so active work is interrupted, not completed.
    if (result.acknowledged) yield* Deferred.succeed(result.acknowledged, undefined)
    if (result.held) yield* Deferred.succeed(result.held, undefined)
    // Nothing acknowledges a quiet cancel, so its entry goes now. Notifiers already waiting got its info above.
    if (result.info?.quiet && result.scope) {
      const scope = result.scope
      yield* SynchronizedRef.update(state.jobs, (jobs) => {
        if (jobs.get(id)?.scope !== scope) return jobs
        const next = new Map(jobs)
        next.delete(id)
        return next
      })
    }
    // Quiet and teardown cancels send no completion notice of their own. Let held ancestors recheck
    // whether this cancellation removed their last piece of blocking work.
    if (result.cancelled && result.info && (mode === "quiet" || mode === "teardown" || result.info.quiet)) {
      yield* notifySettled(result.info)
    }
    return result.info
  }, Effect.uninterruptible)

  const cancel: Interface["cancel"] = Effect.fn("Job.cancel")((id, options, execution) =>
    typeof options === "string"
      ? cancelInternal(id, "caller", options, execution?.execution)
      : cancelInternal(id, options?.quiet ? "quiet" : "caller", undefined, execution?.execution),
  )

  const cancelSession: Interface["cancelSession"] = Effect.fn("Job.cancelSession")(function* (sessionID, options) {
    const ids = [...(yield* SynchronizedRef.get(state.jobs)).values()]
      .filter((job) => job.info.status === "running" && matchesSession(job, sessionID))
      .map((job) => job.info.id)
    const cancelled = yield* Effect.forEach(ids, (id) => cancelInternal(id, options?.quiet ? "quiet" : "teardown"))
    yield* db
      .delete(JobTable)
      .where(or(eq(JobTable.session_id, sessionID), eq(JobTable.child_session_id, sessionID)))
      .run()
      .pipe(Effect.orDie)
    yield* SynchronizedRef.update(state.jobs, (jobs) => {
      const next = new Map(jobs)
      for (const [id, job] of jobs) {
        if (matchesSession(job, sessionID)) next.delete(id)
      }
      return next
    })
    return cancelled.filter((info): info is Info => info !== undefined)
  })

  const pendingBackground: Interface["pendingBackground"] = Effect.gen(function* () {
    const rows = yield* db
      .select()
      .from(JobTable)
      .orderBy(asc(JobTable.time_created), asc(JobTable.notification_id))
      .all()
      .pipe(Effect.orDie)
    return Array.filterMap(rows, (row) =>
      decodeBackground({
        id: row.id,
        notificationID: row.notification_id,
        recovery: row.recovery,
        status: row.status,
        ...(row.output !== null ? { output: row.output } : {}),
        ...(row.error !== null ? { error: row.error } : {}),
      }),
    )
  }).pipe(Effect.withSpan("Job.pendingBackground"))

  const detachedManagedShells = (jobs: ReadonlyMap<string, Active>) =>
    db
      .select({ id: JobTable.id, recovery: JobTable.recovery })
      .from(JobTable)
      .where(and(eq(JobTable.kind, "shell"), eq(JobTable.status, "running")))
      .all()
      .pipe(
        Effect.orDie,
        Effect.map((rows) =>
          rows.flatMap((row) => {
            if (jobs.has(row.id)) return []
            const parsed = decodeRecovery(row.recovery)
            return Option.isSome(parsed) && isManagedShell(parsed.value)
              ? [{ id: row.id, recovery: parsed.value }]
              : []
          }),
        ),
      )

  const runningBackground: Interface["runningBackground"] = Effect.gen(function* () {
    const jobs = yield* SynchronizedRef.get(state.jobs)
    const running = [...jobs.values()].flatMap((job) =>
      job.isBackgrounded && job.info.status === "running" && !job.settling && !job.consumed && job.recovery
        ? [job.recovery]
        : [],
    )
    const detached = (yield* detachedManagedShells(jobs)).map((item) => item.recovery)
    const suspended = (yield* pendingBackground).flatMap((job) => {
      const recovery = job.recovery
      if (job.status !== "running" || recovery.kind !== "subagent" || recovery.pluginID === undefined) return []
      const active = jobs.get(recovery.childSessionID)
      if (active?.recovery?.kind === "subagent" && active.recovery.generation === recovery.generation) return []
      return [recovery]
    })
    return [...running, ...detached, ...suspended]
  }).pipe(Effect.withSpan("Job.runningBackground"))

  const unacknowledgedBackground: Interface["unacknowledgedBackground"] = Effect.gen(function* () {
    const jobs = yield* SynchronizedRef.get(state.jobs)
    const live = [...jobs.values()].flatMap((job) =>
      job.isBackgrounded && !job.consumed && job.recovery ? [{ id: job.info.id, recovery: job.recovery }] : [],
    )
    const pending = yield* detachedManagedShells(jobs)
    return [...live, ...pending]
  }).pipe(Effect.withSpan("Job.unacknowledgedBackground"))

  const acknowledged: Interface["acknowledged"] = Effect.fn("Job.acknowledged")(function* (id) {
    return (yield* SynchronizedRef.get(state.jobs)).get(id)?.acknowledged
  })

  const hold: Interface["hold"] = Effect.fnUntraced(function* (id, afterSeq) {
    yield* SynchronizedRef.modifyEffect(state.jobs, (jobs) =>
      Effect.gen(function* () {
        const job = jobs.get(id)
        if (!job || job.info.status !== "running") return [undefined, jobs] as const
        const recovery =
          afterSeq !== undefined && job.recovery?.kind === "subagent" && job.recovery.afterSeq === undefined
            ? { ...job.recovery, afterSeq }
            : job.recovery
        const changed = recovery !== job.recovery
        const retired = job.held && recovery?.kind === "subagent" && recovery.pluginID !== undefined &&
          (yield* Deferred.isDone(job.held))
        const held = retired ? undefined : job.held
        if (!changed && held) return [undefined, jobs] as const
        const next = {
          ...job,
          ...(recovery ? { recovery } : {}),
          held: held ?? (yield* Deferred.make<void>()),
        }
        if (changed && next.isBackgrounded) yield* persistBackground(next)
        return [undefined, new Map(jobs).set(id, next)] as const
      }),
    )
  })

  const subagentAfterSeq: Interface["subagentAfterSeq"] = Effect.fnUntraced(function* (id) {
    const job = (yield* SynchronizedRef.get(state.jobs)).get(id)
    return job?.recovery?.kind === "subagent" ? job.recovery.afterSeq : undefined
  })

  const awaitHeld: Interface["awaitHeld"] = Effect.fnUntraced(function* (id) {
    const held = (yield* SynchronizedRef.get(state.jobs)).get(id)?.held
    if (held) yield* Deferred.await(held)
  })

  const pendingHold: Interface["pendingHold"] = Effect.fnUntraced(function* (id, generation) {
    const job = (yield* SynchronizedRef.get(state.jobs)).get(id)
    const held = job?.info.generation === generation ? job.held : undefined
    if (held && !(yield* Deferred.isDone(held))) return Deferred.await(held)
  })

  const unhold: Interface["unhold"] = Effect.fnUntraced(function* (id) {
    const held = (yield* SynchronizedRef.get(state.jobs)).get(id)?.held
    if (held) yield* Deferred.succeed(held, undefined)
  })

  const onSettled: Interface["onSettled"] = Effect.fn("Job.onSettled")(function* (listener) {
    settledListeners.add(listener)
    return Effect.sync(() => void settledListeners.delete(listener))
  })

  const rehydrate: Interface["rehydrate"] = Effect.fn("Job.rehydrate")(function* (input) {
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const row = yield* db
          .select({ time_created: JobTable.time_created })
          .from(JobTable)
          .where(eq(JobTable.notification_id, input.notificationID))
          .get()
          .pipe(Effect.orDie)
        const started_at = row?.time_created ?? (yield* Clock.currentTimeMillis)
        return yield* create({
          id: input.id,
          generation: input.generation,
          type: input.type,
          title: input.title,
          metadata: input.metadata,
          recovery: input.recovery,
          notificationID: input.notificationID,
          background: true,
          cancel: input.cancel,
          held: input.held,
          started_at,
          persist: false,
          run: restore(input.run),
        })
      }),
    )
  })

  const completeBackground: Interface["completeBackground"] = Effect.fn("Job.completeBackground")((notificationID) =>
    SynchronizedRef.updateEffect(state.jobs, (jobs) =>
      Effect.gen(function* () {
        const row = yield* db.delete(JobTable).where(eq(JobTable.notification_id, notificationID)).returning({
            id: JobTable.id, kind: JobTable.kind, title: JobTable.title,
            status: JobTable.status, started: JobTable.time_created, recovery: JobTable.recovery,
          }).get().pipe(Effect.orDie)
        const entry = [...jobs].find(([, job]) => job.info.notificationID === notificationID)
        if (!entry) {
          // Clients can list a detached script or subagent whose row no live job owns, so tell them it ended.
          if (
            (row?.kind === "codemode" || row?.kind === "subagent") &&
            row.status === "running" &&
            jobs.get(row.id)?.info.status !== "running"
          ) {
            yield* updated(
              JobList.item(
                {
                  id: row.id,
                  status: "cancelled",
                  title: row.title ?? undefined,
                  started_at: row.started,
                  completed_at: yield* Clock.currentTimeMillis,
                },
                row.recovery,
              ),
            )
          }
          return jobs
        }
        yield* Deferred.succeed(entry[1].acknowledged, undefined)
        if (entry[1].held && entry[1].info.status === "running") yield* Deferred.succeed(entry[1].held, undefined)
        // Still-running work keeps its entry, but must not persist its row again when it settles.
        if (
          entry[1].info.status === "running" ||
          (entry[1].recovery?.kind === "subagent" && entry[1].recovery.pluginID !== undefined)
        )
          return new Map(jobs).set(entry[0], { ...entry[1], consumed: true })
        const next = new Map(jobs)
        next.delete(entry[0])
        return next
      }),
    ),
  )

  const currentGeneration: Interface["currentGeneration"] = Effect.fn("Job.currentGeneration")(
    function* (id, runGeneration) {
      const job = (yield* SynchronizedRef.get(state.jobs)).get(id)
      if (!job || (runGeneration !== undefined && job.info.generation !== runGeneration)) return undefined
      const running = job.info.status === "running" && !job.settling
      // A completed or settling job no longer sets the next report's boundary. Error and
      // cancellation notices do not include earlier replies, so keep their cursor if available.
      const afterSeq =
        job.recovery?.kind === "subagent" && !job.settling && job.info.status !== "completed"
          ? job.recovery.afterSeq
          : undefined
      return {
        generation: job.generation,
        running,
        ...(afterSeq === undefined ? {} : { unreportedAfterSeq: afterSeq }),
      }
    },
  )

  const isCancelled: Interface["isCancelled"] = Effect.fn("Job.isCancelled")(function* (id) {
    return (yield* SynchronizedRef.get(state.jobs)).get(id)?.cancelledByCaller === true
  })

  const retireSubagentCursor: Interface["retireSubagentCursor"] = (id, generation) =>
    SynchronizedRef.update(state.jobs, (jobs) => {
      const job = jobs.get(id)
      if (job?.generation !== generation || job.recovery?.kind !== "subagent") return jobs
      const { afterSeq, ...recovery } = job.recovery
      return afterSeq === undefined ? jobs : new Map(jobs).set(id, { ...job, recovery })
    })

  const prepareSubagentReport: Interface["prepareSubagentReport"] = Effect.fn("Job.prepareSubagentReport")(
    function* (id, boundGeneration, creationTickCancelled, handoffGeneration) {
      return yield* SynchronizedRef.modify(state.jobs, (jobs): readonly [SubagentReportState, Map<string, Active>] => {
        const job = jobs.get(id)
        // A generation reports at most once, even when an earlier attempt only observed a cancel.
        if (!job || job.reported) {
          return [{ mode: "none" }, jobs]
        }
        const live = job.info.status === "running" && !job.settling
        if (
          handoffGeneration !== undefined &&
          (!live ||
            job.info.generation !== handoffGeneration ||
            !job.held ||
            Deferred.isDoneUnsafe(job.held) ||
            job.recovery?.kind !== "subagent" ||
            job.recovery.pluginID !== undefined)
        ) return [{ mode: "none" }, jobs]
        if (job.recovery?.kind === "subagent" && job.recovery.pluginID !== undefined) {
          const report: SubagentReportState = job.held && !Deferred.isDoneUnsafe(job.held)
            ? { mode: "foreground", releaseHold: Deferred.succeed(job.held, undefined).pipe(Effect.asVoid) }
            : { mode: "foreground" }
          if (live) return [report, jobs]
          const matches =
            boundGeneration === job.generation ||
            (boundGeneration === undefined && creationTickCancelled === true && job.info.status === "cancelled")
          if (!matches) return [{ mode: "none" }, jobs]
          return [report, new Map(jobs).set(id, { ...job, reported: true })]
        }
        if (!job.isBackgrounded || !job.info.notificationID || job.recovery?.kind !== "subagent") {
          return [{ mode: "none" }, jobs]
        }
        // A cancel within this busy period already consumed the live entry, but it still belongs
        // here. A creation-tick interruption never bound a generation, so any cancel matches.
        const cancelled =
          job.info.status === "cancelled" && (boundGeneration === undefined || job.generation === boundGeneration)
        if (!live && !cancelled) return [{ mode: "none" }, jobs]
        const updated: Active = {
          ...job,
          reported: true,
          ...(job.info.status === "running" ? { settling: true } : {}),
        }
        const next = new Map(jobs).set(id, updated)
        return [
          {
            mode: "background",
            notificationID: job.info.notificationID,
            recovery: job.recovery,
            startedAt: job.info.started_at,
          },
          next,
        ]
      })
    },
  )

  // Called from inside Bus.publish's BEGIN IMMEDIATE commit callback: pure SQL only, never state.jobs.
  const recordSubagentReport: Interface["recordSubagentReport"] = Effect.fn("Job.recordSubagentReport")(
    function* (report) {
      const now = yield* Clock.currentTimeMillis
      yield* upsertBackground({
        notification_id: report.notificationID,
        id: report.recovery.childSessionID,
        session_id: report.recovery.parentSessionID,
        child_session_id: report.recovery.childSessionID,
        kind: "subagent",
        title: report.recovery.description,
        status: report.status,
        output: report.output ?? null,
        error: report.error ?? null,
        recovery: report.recovery,
        time_created: report.startedAt ?? now,
        time_updated: now,
      })
    },
  )

  const deleteBackgroundRow: Interface["deleteBackgroundRow"] = Effect.fn("Job.deleteBackgroundRow")((notificationID) =>
    db.delete(JobTable).where(eq(JobTable.notification_id, notificationID)).run().pipe(Effect.orDie, Effect.asVoid),
  )

  const managedShellRecovery = (
    id: string,
    sessionID: SessionSchema.ID,
    label: string,
  ): Extract<Recovery, { kind: "shell" }> => ({
    kind: "shell",
    sessionID,
    shellID: id,
    command: label,
    managed: true,
  })

  const trackManagedShell: Interface["trackManagedShell"] = Effect.fn("Job.trackManagedShell")(function* (input) {
    const label = safeManagedShellLabel(input.label)
    return yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const started_at = yield* Clock.currentTimeMillis
        const outcome = yield* SynchronizedRef.modifyEffect(
          state.jobs,
          Effect.fnUntraced(function* (
            jobs,
          ): Effect.fn.Return<readonly [{ readonly created?: Active; readonly updated?: JobInfo }, Map<string, Active>], Error> {
            const existing = jobs.get(input.id)
            if (existing?.info.status === "running" && !existing.settling) {
              if (!isManagedShell(existing.recovery) || existing.recovery.sessionID !== input.sessionID) {
                return yield* Effect.fail(new Error(`Shell ${input.id} is already tracked by another job`))
              }
              if (existing.claimed) yield* Deferred.succeed(existing.claimed, undefined)
              const labelChanged = existing.info.title !== label || existing.recovery.command !== label
              if (!labelChanged && existing.claimed === undefined) return [{}, jobs]
              const recovery: Extract<Recovery, { kind: "shell" }> = { ...existing.recovery, command: label }
              const next: Active = {
                ...existing,
                claimed: undefined,
                info: { ...existing.info, title: label },
                recovery,
              }
              if (labelChanged) yield* persistBackground(next)
              return [
                labelChanged ? { updated: listed(snapshot(next), recovery) } : {},
                new Map(jobs).set(input.id, next),
              ]
            }
            const rows = yield* db
              .select({
                notification_id: JobTable.notification_id,
                title: JobTable.title,
                time_created: JobTable.time_created,
                recovery: JobTable.recovery,
              })
              .from(JobTable)
              .where(and(eq(JobTable.id, input.id), eq(JobTable.kind, "shell"), eq(JobTable.status, "running")))
              .all()
              .pipe(Effect.orDie)
            const matched = rows.find((row) => {
              const parsed = decodeRecovery(row.recovery)
              return Option.isSome(parsed) && isManagedShell(parsed.value) && parsed.value.sessionID === input.sessionID
            })
            const recovery = managedShellRecovery(input.id, input.sessionID, label)
            const job = yield* makeActive({
              id: input.id,
              type: "shell",
              title: label,
              metadata: { sessionID: input.sessionID, shellID: input.id },
              recovery,
              notificationID: matched?.notification_id ?? SessionMessage.ID.create(),
              background: true,
              started_at: matched?.time_created ?? started_at,
              cancel: input.cancel,
            })
            if (matched === undefined || matched.title !== label) yield* persistBackground(job)
            return [{ created: job, updated: listed(snapshot(job), recovery) }, new Map(jobs).set(input.id, job)]
          }),
        )
        if (outcome.updated) yield* updated(outcome.updated)
        if (outcome.created) yield* forkRun(outcome.created, Effect.never)
      }),
    )
  })

  const rehydrateManagedShell: Interface["rehydrateManagedShell"] = Effect.fn("Job.rehydrateManagedShell")(
    function* (input) {
      const label = safeManagedShellLabel(input.label)
      return yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const claimed = yield* Deferred.make<void>()
          const created = yield* SynchronizedRef.modifyEffect(
            state.jobs,
            Effect.fnUntraced(function* (jobs): Effect.fn.Return<readonly [Active | undefined, Map<string, Active>]> {
              const existing = jobs.get(input.id)
              if (existing?.info.status === "running" && !existing.settling) return [undefined, jobs]
              const row = yield* db
                .select({
                  status: JobTable.status,
                  time_created: JobTable.time_created,
                  recovery: JobTable.recovery,
                })
                .from(JobTable)
                .where(eq(JobTable.notification_id, input.notificationID))
                .get()
                .pipe(Effect.orDie)
              // Never resurrect a row deleted by a concurrent release or cancellation.
              if (!row || row.status !== "running") return [undefined, jobs]
              const parsed = decodeRecovery(row.recovery)
              if (Option.isNone(parsed) || !isManagedShell(parsed.value) || parsed.value.sessionID !== input.sessionID)
                return [undefined, jobs]
              const job = yield* makeActive({
                id: input.id,
                type: "shell",
                title: label,
                metadata: { sessionID: input.sessionID, shellID: input.id },
                recovery: managedShellRecovery(input.id, input.sessionID, label),
                notificationID: input.notificationID,
                background: true,
                claimed,
                started_at: row.time_created,
                cancel: input.cancel,
              })
              return [job, new Map(jobs).set(input.id, job)]
            }),
          )
          if (!created) return undefined
          yield* updated(listed(snapshot(created), created.recovery))
          yield* forkRun(created, Effect.never)
          return { generation: created.info.generation, claimed }
        }),
      )
    },
  )

  const cancelUnclaimedManagedShell: Interface["cancelUnclaimedManagedShell"] = Effect.fn(
    "Job.cancelUnclaimedManagedShell",
  )((id, generation) =>
    cancelInternal(id, "quiet", generation, undefined, { onlyManaged: true, onlyIfUnclaimed: true }).pipe(
      Effect.map((info) => info?.quiet === true),
    ),
  )

  const clearDetachedManagedShells = (
    selectRows: Effect.Effect<
      ReadonlyArray<{
        readonly notification_id: SessionMessage.ID
        readonly id: string
        readonly title: string | null
        readonly time_created: number
        readonly recovery: Recovery
      }>
    >,
  ) =>
    SynchronizedRef.modifyEffect(
      state.jobs,
      Effect.fnUntraced(function* (jobs) {
        const rows = yield* selectRows
        const orphaned: Array<{ readonly info: Info; readonly recovery: Recovery }> = []
        const now = yield* Clock.currentTimeMillis
        for (const row of rows) {
          const parsed = decodeRecovery(row.recovery)
          if (Option.isNone(parsed) || !isManagedShell(parsed.value)) continue
          const live = jobs.get(row.id)
          if (live && !isManagedShell(live.recovery)) continue
          if (live?.info.status === "running" && live.info.notificationID === row.notification_id) continue
          yield* deleteBackgroundRow(row.notification_id)
          orphaned.push({
            info: {
              id: row.id,
              generation: row.notification_id,
              type: "shell",
              title: row.title ?? undefined,
              status: "cancelled",
              started_at: row.time_created,
              completed_at: now,
              notificationID: row.notification_id,
              quiet: true,
            },
            recovery: parsed.value,
          })
        }
        return [orphaned, jobs] as const
      }),
    ).pipe(
      Effect.tap((cleared) =>
        Effect.forEach(
          cleared,
          (item) => updated(listed(item.info, item.recovery)).pipe(Effect.andThen(notifySettled(item.info))),
          { discard: true },
        ),
      ),
      Effect.asVoid,
    )

  const releaseManagedShell: Interface["releaseManagedShell"] = Effect.fn("Job.releaseManagedShell")(function* (id) {
    yield* cancelInternal(id, "quiet", undefined, undefined, { onlyManaged: true })
    yield* clearDetachedManagedShells(
      db
        .select({
          notification_id: JobTable.notification_id,
          id: JobTable.id,
          title: JobTable.title,
          time_created: JobTable.time_created,
          recovery: JobTable.recovery,
        })
        .from(JobTable)
        .where(and(eq(JobTable.id, id), eq(JobTable.kind, "shell")))
        .all()
        .pipe(Effect.orDie),
    )
  })

  const cancelManagedShells: Interface["cancelManagedShells"] = Effect.fn("Job.cancelManagedShells")(
    function* (sessionID) {
      const ids = [...(yield* SynchronizedRef.get(state.jobs)).values()]
        .filter(
          (job) =>
            job.info.status === "running" && isManagedShell(job.recovery) && job.recovery.sessionID === sessionID,
        )
        .map((job) => job.info.id)
      yield* Effect.forEach(
        ids,
        (id) => cancelInternal(id, "quiet", undefined, undefined, { onlyManaged: true }),
        { discard: true },
      )
      yield* clearDetachedManagedShells(
        db
          .select({
            notification_id: JobTable.notification_id,
            id: JobTable.id,
            title: JobTable.title,
            time_created: JobTable.time_created,
            recovery: JobTable.recovery,
          })
          .from(JobTable)
          .where(and(eq(JobTable.session_id, sessionID), eq(JobTable.kind, "shell")))
          .all()
          .pipe(Effect.orDie),
      )
    },
  )

  return Service.of({
    get,
    progress,
    start,
    wait,
    block,
    background,
    backgroundAll,
    cancel,
    cancelSession,
    pendingBackground,
    runningBackground,
    unacknowledgedBackground,
    backgroundJobs: JobList.read(db, state.jobs),
    acknowledged,
    hold,
    subagentAfterSeq,
    awaitHeld,
    pendingHold,
    unhold,
    rehydrate,
    onSettled,
    completeBackground,
    isCancelled,
    currentGeneration,
    retireSubagentCursor,
    prepareSubagentReport,
    updateCompletionSnapshot: (notificationID, recovery) =>
      db
        .update(JobTable)
        .set({ recovery })
        .where(eq(JobTable.notification_id, notificationID))
        .run()
        .pipe(Effect.orDie, Effect.asVoid),
    completionMember: completionGroups.lookup,
    finishCompletionMember: completionGroups.finish,
    recordSubagentReport,
    deleteBackgroundRow,
    trackManagedShell,
    rehydrateManagedShell,
    cancelUnclaimedManagedShell,
    releaseManagedShell,
    cancelManagedShells,
  })
})

const layer = Layer.effect(Service, make)

export const node = makeGlobalNode({ service: Service, layer, deps: [Database.node, Bus.node] })
