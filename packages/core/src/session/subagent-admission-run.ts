export * as SubagentAdmissionRun from "./subagent-admission-run.js"

import type {
  AcceptSkillsInput,
  Receipt,
  ReconcileInput,
  RecoveryWork,
  RunRef,
  StartInput,
  SteerInput,
  SteerResult,
  Target,
  WaitInput,
  WaitResult,
} from "@opencode/plugin/subagent"
import type { SessionMessage } from "@opencode/schema/session-message"
import type { Location } from "@opencode/schema/location"
import type { LayerNode } from "@opencode/util/effect/layer-node"
import { Context, Effect, Layer, Schema } from "effect"
import { Node } from "@opencode/util/effect/app-node"
import { Job } from "../job.js"
import { Session } from "../session.js"
import { SessionDrain } from "./drain.js"
import { SessionExecution } from "./execution.js"
import { SessionInbox } from "./inbox.js"
import { requireOpen } from "./session.js"
import { SubagentAdmission } from "./subagent-admission.js"
import { SubagentAdmissionSkills } from "./subagent-admission-skills.js"
import { SubagentAdmissionStore } from "./subagent-admission-store.js"
import { SubagentJob } from "./subagent-job.js"
import { SubagentCompletion } from "./subagent-completion.js"
import { SubagentSteer } from "./subagent-steer.js"
import { SessionStopTree } from "./stop-tree.js"

export interface Interface {
  readonly acceptSkills: (
    pluginID: string,
    input: AcceptSkillsInput,
  ) => Effect.Effect<readonly SessionMessage.SkillActivation[], unknown>
  readonly start: (pluginID: string, input: StartInput) => Effect.Effect<Receipt, unknown>
  readonly steer: (pluginID: string, input: SteerInput) => Effect.Effect<SteerResult, unknown>
  readonly ready: (pluginID: string, input: { readonly run: RunRef }) => Effect.Effect<Receipt, unknown>
  readonly recoveryWork: (pluginID: string, owns: (location: Location.Ref) => boolean) => Effect.Effect<RecoveryWork>
  readonly get: (pluginID: string, input: Target) => Effect.Effect<Receipt | undefined, unknown>
  readonly wait: (pluginID: string, input: WaitInput) => Effect.Effect<WaitResult, unknown>
  readonly cancel: (pluginID: string, input: Target) => Effect.Effect<Receipt, unknown>
  readonly reconcile: (
    pluginID: string,
    input?: ReconcileInput,
  ) => Effect.Effect<readonly Receipt[], unknown>
}

const terminal = (status: SubagentAdmissionStore.Entry["status"]) =>
  status === "completed" || status === "error" || status === "cancelled"
const anchors = (entry: SubagentAdmissionStore.Entry) =>
  entry.invocation.kind === "tool" && entry.invocation.team !== undefined

const activeConflict = (admissionID: string) => new SubagentAdmissionStore.Conflict({
  admissionID,
  reason: "Active generation owner or completion differs",
})

export const make = Effect.gen(function* () {
  const admissions = yield* SubagentAdmissionStore.Service
  const authorization = yield* SubagentAdmission.Service
  const sessions = yield* Session.Service
  const inbox = yield* SessionInbox.Service
  const execution = yield* SessionExecution.Service
  const jobs = yield* Job.Service
  const drains = yield* SessionDrain.Service
  const subagents = yield* SubagentJob.Service
  const { stopTree } = SessionStopTree.make(sessions, jobs)
  const steer = yield* SubagentSteer.make
  const acceptSkills = yield* SubagentAdmissionSkills.make
  const resolve = (entry: SubagentAdmissionStore.Entry, outcome: "started" | "cancelled") =>
    inbox.resolveChild({
      sessionID: entry.parentSessionID,
      admissionID: SubagentAdmissionStore.key(entry.pluginID, entry.admissionID),
      outcome,
    })
  const refresh = Effect.fn(function* (entry: SubagentAdmissionStore.Entry) {
    if (entry.generation === undefined || entry.status === "prepared" || entry.status === "cancelled") return entry
    const pending = yield* jobs.pendingBackground
    const background = pending.find(
      (item) =>
        item.recovery.kind === "subagent" &&
        item.recovery.pluginID === entry.pluginID &&
        item.recovery.generation === entry.generation,
    )
    if (background === undefined || background.status === "running") return entry
    const outcome = yield* subagents.settle({
      id: entry.childSessionID,
      generation: entry.generation,
      status: background.status,
      output: background.output,
      error: background.error,
    })
    const updated = { ...entry, status: outcome.status, output: outcome.output, error: outcome.error }
    yield* admissions.put(updated)
    return updated
  })

  const find = Effect.fn(function* (pluginID: string, target: Target) {
    if ("admissionID" in target) return yield* admissions.get(pluginID, target.admissionID)
    const entries = yield* admissions.forChild(target.run.childSessionID, target.run.generation)
    return entries.find((entry) => entry.pluginID === pluginID)
  })
  const requireEntry = Effect.fn(function* (pluginID: string, target: Target) {
    const recorded = yield* find(pluginID, target)
    const entry = recorded === undefined ? undefined : yield* refresh(recorded)
    if (entry === undefined)
      return yield* new SubagentAdmissionStore.Conflict({
        admissionID: "admissionID" in target ? target.admissionID : target.run.generation,
        reason: "Unknown admission or generation",
      })
    return entry
  })
  const activate = Effect.fn(function* (
    entry: SubagentAdmissionStore.Entry,
    recovered?: Extract<Job.Recovery, { kind: "subagent" }>,
    handoff?: { readonly generation: string; readonly conflict: SubagentAdmissionStore.Conflict },
  ) {
    if (entry.start === undefined || entry.generation === undefined) return SubagentAdmission.receipt(entry)
    yield* authorization.check(entry, recovered ? "resume" : "start")
    const start = entry.start
    const generation = entry.generation
    const prompt = {
      sessionID: entry.childSessionID,
      id: start.promptID,
      ...start.prompt,
      metadata: start.metadata,
      delivery: start.delivery,
      resume: false as const,
      ...(entry.skills === undefined
        ? {}
        : { acceptedSkillActivations: entry.skills.selections.map((selection) => selection.activationID) }),
    }
    const recovery = {
      kind: "subagent" as const,
      parentSessionID: entry.parentSessionID,
      childSessionID: entry.childSessionID,
      agent: entry.agent,
      description: entry.description,
      pluginID: entry.pluginID,
      admissionID: entry.admissionID,
      generation,
      completion: start.completion,
      completionGroup: start.completionGroup,
      afterSeq: recovered?.afterSeq,
      completionMember: recovered?.completionMember,
    }
    const launch = Effect.fnUntraced(function* (publish: Effect.Effect<unknown, unknown>) {
      if (start.delivery === "steer") yield* execution.bindPrompt?.(generation, start.promptID) ?? Effect.void
      yield* publish
      const info = yield* subagents.start(recovery, start.promptID, handoff && { cancel: inbox.cancelLocked })
      if (info.generation !== generation)
        return yield* new SubagentAdmissionStore.Conflict({
          admissionID: entry.admissionID,
          reason: "Child generation changed",
        })
      const running = { ...entry, status: "running" as const }
      yield* admissions.put(running)
      // Resolved explicitly: a steering follow-up joining an active generation starts no new Job.
      yield* resolve(running, "started")
      yield* subagents.background(recovery)
      return SubagentAdmission.receipt(running)
    })
    if (handoff === undefined) return yield* launch(sessions.prompt(prompt))
    yield* requireOpen(yield* sessions.get(entry.childSessionID))
    // Run prompt hooks before taking the inbox lock. A wake may ring during the handoff,
    // but its drain cannot start until the new Job and prompt are installed.
    return yield* sessions.withPreparedPrompt(prompt, (prepared) =>
      inbox.serialized(entry.childSessionID, Effect.gen(function* () {
        if (!(yield* execution.finishHeldSubagent?.(entry.childSessionID, handoff.generation) ?? Effect.succeed(false)))
          return yield* handoff.conflict
        yield* admissions.put(entry)
        return yield* launch(prepared.publish())
      })),
    )
  })
  const wait = Effect.fn(function* (pluginID: string, input: WaitInput) {
    const entry = yield* requireEntry(pluginID, { run: input.run })
    if (entry.status !== "running")
      return { receipt: SubagentAdmission.receipt(entry), timedOut: entry.status === "accepted" }
    const result = yield* drains.awaiting(
      input.run.childSessionID,
      jobs.wait({
        id: input.run.childSessionID,
        generation: input.run.generation,
        timeout: input.timeout,
      }),
      input.caller,
    )
    const info = result.info && (yield* subagents.settle(result.info))
    return yield* admissions.serialized(
      Effect.gen(function* () {
        // An owner cancellation stamps the durable entry and consumes the Job, so the stored terminal entry wins
        // over whatever the Job wait saw, and is never overwritten with a pre-cancel copy.
        const current = (yield* find(pluginID, { run: input.run })) ?? entry
        if (terminal(current.status)) return { receipt: SubagentAdmission.receipt(current), timedOut: false }
        if (info === undefined) return { receipt: SubagentAdmission.receipt(current), timedOut: true }
        const updated = { ...current, status: info.status, output: info.output, error: info.error }
        if (!result.timedOut) yield* admissions.put(updated)
        return { receipt: SubagentAdmission.receipt(updated), timedOut: result.timedOut }
      }),
    )
  })
  const start = Effect.fn(function* (pluginID: string, input: StartInput) {
    const receipt = yield* admissions.serialized(
      Effect.gen(function* () {
        const entry = yield* requireEntry(pluginID, { admissionID: input.admissionID })
        if (entry.status !== "prepared") return SubagentAdmission.receipt(entry)
        if (input.completionGroup !== undefined && (input.mode !== "background" || input.completion !== "parent"))
          return yield* new SubagentAdmissionStore.Conflict({
            admissionID: input.admissionID,
            reason: "A completion group requires background mode and parent completion",
          })
        if ((entry.invocation.kind === "team" || anchors(entry)) && input.completion !== "none")
          return yield* new SubagentAdmissionStore.Conflict({
            admissionID: input.admissionID,
            reason: "Team generation requires completion none",
          })
        const promptID =
          input.promptID ?? entry.skills?.promptID ?? SubagentAdmission.promptID(pluginID, input.admissionID)
        const skills = entry.skills
        const requested = input.prompt.skills ?? []
        if (
          skills !== undefined &&
          (promptID !== skills.promptID ||
            requested.length !== skills.selections.length ||
            requested.some(
              (selection, index) =>
                selection.id !== skills.selections[index]?.skill ||
                selection.arguments !== skills.selections[index]?.arguments,
            ))
        )
          return yield* new SubagentAdmissionStore.Conflict({
            admissionID: input.admissionID,
            reason: "Start does not match accepted skills",
          })
        const active = yield* subagents.current(entry.childSessionID, "handoff")
        const owner = active && (yield* admissions.forChild(entry.childSessionID, active.generation)).at(0)
        const handoff = active && owner === undefined && input.mode === "background"
          ? active.generation : undefined
        const join = active && handoff === undefined
        if (join && (owner?.pluginID !== pluginID || owner.start?.completion !== input.completion))
          return yield* activeConflict(input.admissionID)
        const accepted = yield* Schema.decodeUnknownEffect(Schema.fromJsonString(SubagentAdmissionStore.Entry))(
          JSON.stringify({
            ...entry,
            status: "accepted",
            generation: join ? active.generation : crypto.randomUUID(),
            start: { ...input, promptID },
          }),
        )
        if (handoff !== undefined) return yield* activate(accepted, undefined, {
          generation: handoff, conflict: activeConflict(entry.admissionID),
        })
        yield* authorization.check(accepted)
        yield* admissions.put(accepted)
        return yield* activate(accepted)
      }),
    )
    if (input.mode === "foreground" && receipt.run !== undefined && receipt.status === "running")
      return (yield* wait(pluginID, { run: receipt.run }).pipe(
        Effect.onInterrupt(() => cancel(pluginID, { admissionID: receipt.admissionID }).pipe(Effect.orDie)),
      )).receipt
    return receipt
  })
  const ready = Effect.fn(function* (pluginID: string, input: { readonly run: RunRef }) {
    return yield* admissions.serialized(
      Effect.gen(function* () {
        const entry = yield* requireEntry(pluginID, { run: input.run })
        const pending = yield* jobs.pendingBackground
        const background = pending.find(
          (item) =>
            item.recovery.kind === "subagent" &&
            item.recovery.pluginID === pluginID &&
            item.recovery.generation === input.run.generation,
        )
        if (background !== undefined && background.status !== "running" && background.recovery.kind === "subagent") {
          // The notification ID is shared with notify, so the report that wins must already carry the undelivered note.
          const outcome = yield* subagents.settle({
            id: entry.childSessionID,
            generation: input.run.generation,
            status: background.status,
            output: background.output,
            error: background.error,
          })
          yield* SubagentCompletion.deliver(sessions, jobs, {
            ...background,
            ...outcome,
            recovery: background.recovery,
            unreportedAnswers: entry.unreportedAnswers,
          })
          return SubagentAdmission.receipt(entry)
        }
        if (entry.status !== "accepted" && entry.status !== "running") return SubagentAdmission.receipt(entry)
        const active = yield* subagents.current(entry.childSessionID, "handoff")
        if (active?.generation === input.run.generation) return SubagentAdmission.receipt(entry)
        if (active !== undefined) {
          const conflict = new SubagentAdmissionStore.Conflict({
            admissionID: entry.admissionID,
            reason: "Recovered generation was superseded",
          })
          if (entry.status === "accepted" && entry.start?.mode === "background" && background === undefined &&
            (yield* admissions.forChild(entry.childSessionID, active.generation)).length === 0)
            return yield* activate(entry, undefined, { generation: active.generation, conflict })
          return yield* conflict
        }
        const resumed =
          entry.status === "running" &&
          background?.recovery.kind === "subagent" &&
          background.recovery.childSessionID === entry.childSessionID &&
          background.recovery.parentSessionID === entry.parentSessionID &&
          background.recovery.agent === entry.agent
        return yield* activate(entry, resumed ? background.recovery : undefined)
      }),
    )
  })
  // Runs under the store lock. Revoking an anchor keeps its historical outcome and ends every later team generation it authorized.
  // Runs under the store lock: ends one non-terminal generation and interrupts any pending authorization.
  const stop = Effect.fn(function* (pluginID: string, entry: SubagentAdmissionStore.Entry) {
    const peers =
      entry.generation === undefined
        ? [entry]
        : (yield* admissions.forChild(entry.childSessionID, entry.generation)).filter((peer) => peer.pluginID === pluginID)
    const pending = entry.status === "authorizing" ? [] : yield* sessions.inbox(entry.childSessionID)
    for (const peer of peers) {
      if (peer.start !== undefined && pending.some((item) => item.id === peer.start?.promptID))
        yield* sessions
          .cancelInbox({ sessionID: peer.childSessionID, inboxID: peer.start.promptID })
          .pipe(Effect.catchTag("Session.InboxConflictError", () => Effect.void))
      yield* admissions.put({ ...peer, status: "cancelled", ownerCancelled: true })
      yield* resolve(peer, "cancelled")
    }
    if (entry.generation !== undefined) {
      const info = yield* jobs.get(entry.childSessionID)
      if (info?.generation === entry.generation && info.status === "running") {
        yield* sessions.interrupt(entry.childSessionID)
        const cancelled = yield* jobs.cancel(entry.childSessionID, entry.generation)
        // The caller already has the outcome; consume the durable notification so restart does not wake the parent.
        if (cancelled?.notificationID !== undefined) {
          const member = yield* jobs.completionMember(
            entry.parentSessionID,
            entry.childSessionID,
            cancelled.notificationID,
          )
          if (!member) yield* jobs.completeBackground(cancelled.notificationID)
        }
      }
      // After a restart the row can outlive its Job: a recovery that failed before `ready` never started one.
      yield* subagents.settleOrphans(entry.childSessionID)
      yield* jobs.cancelManagedShells(entry.childSessionID)
    }
    yield* admissions.cancelAuthorization(
      pluginID,
      entry.admissionID,
      SubagentAdmission.receipt({ ...entry, status: "cancelled" }),
    )
  })
  // Revoking an anchor keeps its historical outcome and ends every later team generation it authorized.
  const cancelEntry = Effect.fn(function* (pluginID: string, entry: SubagentAdmissionStore.Entry) {
    const revoke = anchors(entry) && entry.revoked !== true
    if (terminal(entry.status) && !revoke) return SubagentAdmission.receipt(entry)
    if (!terminal(entry.status)) yield* stop(pluginID, entry)
    const cancelled = terminal(entry.status)
      ? { ...entry, revoked: true as const }
      : {
          ...entry,
          status: "cancelled" as const,
          ownerCancelled: true as const,
          ...(revoke ? { revoked: true as const } : {}),
        }
    yield* admissions.put(cancelled)
    if (revoke) {
      // `anchorFor` accepts a team generation only for the anchor's own child session.
      const bound = (yield* admissions.forChild(entry.childSessionID)).filter(
        (peer) =>
          peer.pluginID === pluginID &&
          !terminal(peer.status) &&
          peer.invocation.kind === "team" &&
          peer.invocation.provisioningAdmissionID === entry.admissionID,
      )
      yield* Effect.forEach(bound, (peer) => stop(pluginID, peer), { discard: true })
    }
    return SubagentAdmission.receipt(cancelled)
  })
  const cancel = Effect.fn(function* (pluginID: string, target: Target) {
    const receipt = yield* admissions.serialized(
      requireEntry(pluginID, target).pipe(Effect.flatMap((entry) => cancelEntry(pluginID, entry))),
    )
    // A revoked member never works again, so its own background work must not wake it. This waits for the child to
    // stop, and its running tools can need the lock, so it runs after the lock is released. A retry repeats it.
    if (receipt.revoked) yield* stopTree(receipt.childSessionID)
    return receipt
  })
  return {
    acceptSkills,
    start,
    steer,
    ready,
    recoveryWork: (pluginID: string, owns: (location: Location.Ref) => boolean) => Effect.gen(function* () {
      const active = (yield* admissions.list(pluginID, { scope: "recovery" })).flatMap((entry) =>
        !terminal(entry.status) && entry.generation !== undefined
          ? [{ childSessionID: entry.childSessionID, generation: entry.generation }]
          : [],
      )
      const reports: RunRef[] = []
      for (const job of yield* jobs.pendingBackground) {
        const recovery = job.recovery
        if (job.status === "running" || recovery.kind !== "subagent" ||
          recovery.pluginID !== pluginID || recovery.generation === undefined) continue
        const parent = yield* sessions.get(recovery.parentSessionID).pipe(
          Effect.catchTag("Session.NotFoundError", () => Effect.succeed(undefined)),
        )
        if (parent && owns(parent.location)) {
          reports.push({ childSessionID: recovery.childSessionID, generation: recovery.generation })
        }
      }
      return { active, reports }
    }),
    wait,
    cancel,
    get: (pluginID: string, target: Target) =>
      admissions.serialized(
        Effect.gen(function* () {
          const entry = yield* find(pluginID, target)
          return entry === undefined ? undefined : SubagentAdmission.receipt(yield* refresh(entry))
        }),
      ),
    // Reconciliation also resolves preparation markers left by a crash after start or cancellation.
    reconcile: (pluginID: string, input?: ReconcileInput) =>
      admissions.serialized(
        admissions.list(pluginID, input).pipe(
          Effect.flatMap((entries) => Effect.forEach(entries, refresh)),
          Effect.tap((entries) =>
            Effect.forEach(
              entries,
              (entry) =>
                entry.status === "cancelled"
                  ? resolve(entry, "cancelled")
                  : entry.status === "running" || entry.status === "completed" || entry.status === "error"
                    ? resolve(entry, "started")
                    : Effect.void,
              { discard: true },
            ),
          ),
          Effect.map((entries) => entries.map(SubagentAdmission.receipt)),
        ),
      ),
  }
})

export class Service extends Context.Service<Service, Interface>()("@opencode/SubagentAdmissionRun") {}
export const node: LayerNode.Provider<Service, never, typeof Node.tags.values.location> = Node.makeLocationNode({
  service: Service,
  layer: Layer.effect(Service, make),
  deps: [
    SubagentAdmissionStore.node,
    SubagentAdmission.node,
    Session.node,
    SessionInbox.node,
    SessionExecution.node,
    Job.node,
    SubagentJob.node,
    SessionDrain.node,
  ],
})
