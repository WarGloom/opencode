export * as SubagentAdmissionStore from "./subagent-admission-store.js"

import { and, eq, gte, inArray, lt, sql } from "drizzle-orm"
import { Context, Deferred, Effect, Exit, Layer, Schema, SynchronizedRef } from "effect"
import type { Receipt, ReconcileInput } from "@opencode/plugin/subagent"
import { isDeepStrictEqual } from "node:util"
import { Node } from "@opencode/util/effect/app-node"
import { Agent } from "@opencode/schema/agent"
import { Model } from "@opencode/schema/model"
import { Permission } from "@opencode/schema/permission"
import { PromptInput } from "@opencode/schema/prompt-input"
import { Location } from "@opencode/schema/location"
import { Skill } from "@opencode/schema/skill"
import { KV, prefixEnd } from "../kv.js"
import { KVTable, NativeAdmissionKV } from "../kv/sql.js"
import { Database } from "../database/database.js"
import { SessionChildPreparationTable } from "./sql.js"
import { SessionSchema } from "./schema.js"
import { SessionMessage } from "./message.js"
import { Name as CompletionGroupName } from "./subagent-completion-group.js"

const Invocation = Schema.Struct({
  agent: Agent.ID,
  kind: Schema.Literals(["tool", "command", "team"]),
  messageID: Schema.optionalKey(SessionMessage.ID),
  toolCallID: Schema.optionalKey(Schema.String),
  invocationID: Schema.optionalKey(Schema.String),
  command: Schema.optionalKey(Schema.String),
  teamRunID: Schema.optionalKey(Schema.String),
  member: Schema.optionalKey(Schema.String),
  team: Schema.optionalKey(Schema.Struct({ teamRunID: Schema.String, member: Schema.String })),
  provisioningAdmissionID: Schema.optionalKey(Schema.String),
})

const Start = Schema.Struct({
  promptID: SessionMessage.ID,
  prompt: PromptInput.Prompt,
  metadata: Schema.optionalKey(Schema.Record(Schema.String, Schema.Json)),
  delivery: Schema.Literals(["queue", "steer"]),
  mode: Schema.Literals(["foreground", "background"]),
  completion: Schema.Literals(["parent", "none"]),
  completionGroup: Schema.optionalKey(CompletionGroupName),
})

// The ordered skill batch is journaled before activation so a changed retry is rejected.
const Skills = Schema.Struct({
  promptID: SessionMessage.ID,
  selections: Schema.Array(
    Schema.Struct({
      activationID: Skill.ActivationID,
      skill: Skill.ID,
      arguments: Schema.optionalKey(Schema.String),
    }),
  ),
})

export const Entry = Schema.Struct({
  pluginID: Schema.String,
  admissionID: Schema.String,
  parentSessionID: SessionSchema.ID,
  childSessionID: SessionSchema.ID,
  agent: Agent.ID,
  model: Model.Ref,
  maxDepth: Schema.Number,
  description: Schema.String,
  permissionAction: Schema.Literals(["subagent", "call_omo_agent"]),
  invocation: Invocation,
  targetKind: Schema.Literals(["create", "existing"]),
  location: Schema.optionalKey(Location.Ref),
  permissions: Schema.optionalKey(Permission.Ruleset),
  status: Schema.Literals(["authorizing", "prepared", "accepted", "running", "completed", "error", "cancelled"]),
  generation: Schema.optionalKey(Schema.String),
  start: Schema.optionalKey(Start),
  output: Schema.optionalKey(Schema.String),
  outputModel: Schema.optionalKey(Model.Ref),
  unreportedAnswers: Schema.optionalKey(Schema.String),
  error: Schema.optionalKey(Schema.String),
  skills: Schema.optionalKey(Skills),
  // Revocation removes future team authority without rewriting the historical outcome.
  revoked: Schema.optionalKey(Schema.Literal(true)),
  // Set when the owning plugin cancelled this generation; its completion then wakes no parent.
  ownerCancelled: Schema.optionalKey(Schema.Literal(true)),
})
export type Entry = typeof Entry.Type

export class Conflict extends Schema.TaggedError<Conflict>()("SubagentAdmission.Conflict", {
  admissionID: Schema.String,
  reason: Schema.String,
}) {}

const prefix = NativeAdmissionKV.prefix
const pluginPrefix = (pluginID: string) => `${prefix}${encodeURIComponent(pluginID)}:`

const resumable = ["accepted", "running"] as const
const unfinished = ["authorizing", "prepared", ...resumable] as const
export const key = (pluginID: string, admissionID: string) =>
  `${pluginPrefix(pluginID)}${encodeURIComponent(admissionID)}`

export const make = Effect.gen(function* () {
  const kv = yield* KV.Service
  const database = yield* Database.Service
  const lock = yield* SynchronizedRef.make(undefined)
  const preparing = new Map<
    string,
    {
      readonly admissionKey: string
      readonly binding: Entry
      readonly result: Deferred.Deferred<Receipt, unknown>
      readonly cancelled: Deferred.Deferred<Receipt>
    }
  >()
  const read = Effect.fn(function* (admissionKey: string) {
    const value = yield* kv.get(admissionKey)
    if (value === undefined) return undefined
    return yield* Schema.decodeUnknownEffect(Entry)(value).pipe(Effect.orDie)
  })
  const get = (pluginID: string, admissionID: string) => read(key(pluginID, admissionID))
  const put = (entry: Entry) =>
    Schema.decodeUnknownEffect(Schema.fromJsonString(Entry))(JSON.stringify(entry)).pipe(
      Effect.flatMap(Schema.encodeEffect(Entry)),
      Effect.flatMap((value) => Schema.decodeUnknownEffect(Schema.Json)(value)),
      Effect.flatMap((value) => kv.set(key(entry.pluginID, entry.admissionID), value)),
      Effect.orDie,
    )
  const readKeys = (keys: readonly string[]) =>
    Effect.forEach(keys, read).pipe(Effect.map((entries) => entries.filter((entry) => entry !== undefined)))

  const list = Effect.fn(function* (pluginID: string, input?: ReconcileInput) {
    const lower = pluginPrefix(pluginID)
    const upper = prefixEnd(lower)
    const parent = input?.parentSessionID
    if (parent === undefined && input?.scope !== "recovery") {
      const entries: Entry[] = []
      let after: string | undefined
      do {
        const page = yield* kv.scan({ prefix: lower, after })
        for (const entry of page.entries) {
          entries.push(yield* Schema.decodeUnknownEffect(Entry)(entry.value).pipe(Effect.orDie))
        }
        after = page.next
      } while (after !== undefined)
      return entries
    }
    const rows = yield* database.db
      .select({ key: sql`${KVTable.key}`.mapWith(KVTable.key) })
      .from(
        parent === undefined
          ? sql`${KVTable} indexed by kv_native_admission_status_idx`
          : sql`${KVTable} indexed by kv_native_admission_parent_idx`,
      )
      .where(
        and(
          NativeAdmissionKV.predicate,
          gte(KVTable.key, lower),
          upper === undefined ? undefined : lt(KVTable.key, upper),
          parent === undefined ? undefined : eq(NativeAdmissionKV.parent, parent),
          input?.scope === "recovery" ? inArray(NativeAdmissionKV.status, unfinished) : undefined,
        ),
      )
      .all()
      .pipe(Effect.orDie)
    if (input?.scope !== "recovery") return yield* readKeys(rows.map((row) => row.key).sort())

    // A terminal admission can still own a prepared marker if the process died before resolving it.
    const pending = yield* database.db
      .select({ key: SessionChildPreparationTable.admission_id })
      .from(SessionChildPreparationTable)
      .where(
        and(
          sql`status = 'prepared'`,
          gte(SessionChildPreparationTable.admission_id, lower),
          upper === undefined ? undefined : lt(SessionChildPreparationTable.admission_id, upper),
          parent === undefined ? undefined : eq(SessionChildPreparationTable.session_id, parent),
        ),
      )
      .all()
      .pipe(Effect.orDie)
    return yield* readKeys([...new Set([...rows, ...pending].map((row) => row.key))].sort())
  })
  const resumableChildren = database.db
    .select({ id: NativeAdmissionKV.child.mapWith(SessionSchema.ID.make) })
    .from(sql`${KVTable} indexed by kv_native_admission_status_idx`)
    .where(and(NativeAdmissionKV.predicate, inArray(NativeAdmissionKV.status, resumable)))
    .all()
    .pipe(
      Effect.orDie,
      Effect.map((rows) => new Set(rows.map((row) => row.id))),
    )

  /** The admissions of one child session in key order, or only those of one of its generations. */
  const forChild = Effect.fn(function* (childSessionID: string, generation?: string) {
    const rows = yield* database.db
      .select({ key: sql`${KVTable.key}`.mapWith(KVTable.key) })
      .from(sql`${KVTable} indexed by kv_native_admission_child_idx`)
      .where(
        and(
          NativeAdmissionKV.predicate,
          eq(NativeAdmissionKV.child, childSessionID),
          generation === undefined ? undefined : eq(NativeAdmissionKV.generation, generation),
        ),
      )
      .all()
      .pipe(Effect.orDie)
    return (yield* readKeys(rows.map((row) => row.key).sort())).filter(
      (entry) =>
        entry.childSessionID === childSessionID && (generation === undefined || entry.generation === generation),
    )
  })
  return {
    get,
    put,
    list,
    forChild,
    resumableChildren,
    authorize: <E, R>(
      entry: Entry,
      effect: Effect.Effect<Receipt, E, R>,
      operation: "prepare" | "skills" = "prepare",
    ) =>
      Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const admissionKey = key(entry.pluginID, entry.admissionID)
          const id = `${admissionKey}:${operation}`
          const binding = entry
          const pending = preparing.get(id)
          if (pending !== undefined) {
            if (!isDeepStrictEqual(pending.binding, binding))
              return yield* new Conflict({ admissionID: entry.admissionID, reason: "Admission binding changed" })
            return yield* restore(Deferred.await(pending.result))
          }
          const result = yield* Deferred.make<Receipt, unknown>()
          const cancelled = yield* Deferred.make<Receipt>()
          preparing.set(id, { admissionKey, binding, result, cancelled })
          const exit = yield* restore(Effect.raceFirst(effect, Deferred.await(cancelled))).pipe(Effect.exit)
          yield* Deferred.done(result, exit)
          preparing.delete(id)
          if (Exit.isFailure(exit)) return yield* Effect.failCause(exit.cause)
          return exit.value
        }),
      ),
    cancelAuthorization: (pluginID: string, admissionID: string, receipt: Receipt) =>
      Effect.forEach(
        [...preparing.values()].filter((operation) => operation.admissionKey === key(pluginID, admissionID)),
        (operation) => Deferred.succeed(operation.cancelled, receipt),
        { discard: true },
      ),
    serialized: <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      SynchronizedRef.modifyEffect(lock, () => effect.pipe(Effect.map((value) => [value, undefined] as const))),
  }
})

export class Service extends Context.Service<Service, Effect.Success<typeof make>>()(
  "@opencode/SubagentAdmissionStore",
) {}

export const node = Node.makeGlobalNode({
  service: Service,
  layer: Layer.effect(Service, make),
  deps: [KV.node, Database.node],
})
