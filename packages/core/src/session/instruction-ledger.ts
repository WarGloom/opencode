import { and, asc, desc, eq, gt, lte, sql } from "drizzle-orm"
import { Effect, Option } from "effect"
import { setImmediate } from "node:timers/promises"
import type { Database } from "../database/database.js"
import { EffectDrizzleSqlite } from "../database/drizzle.js"
import { SessionHistory } from "./history.js"
import { InstructionMetadata } from "./instruction-metadata.js"
import type { SessionSchema } from "./schema.js"
import { SessionMessageTable } from "./sql.js"

type DB = Database.Interface["db"]
type Entry = {
  readonly seq: number
  readonly instruction: NonNullable<ReturnType<typeof InstructionMetadata.instruction>>
  readonly text: string
}
type Snapshot = {
  readonly version: number
  readonly after: number | undefined
  readonly entries: readonly Entry[]
  readonly weight: number
}
type Cached = Snapshot & { readonly expiry: ReturnType<typeof setTimeout> }
type ReadFence = { revision: number; readers: number }
type Cache = {
  readonly sessions: Map<SessionSchema.ID, Cached>
  readonly active: Map<SessionSchema.ID, ReadFence>
}

const PageSize = 128
const CacheCapacity = 64
const OptimisticAttempts = 2
const EntryBudget = 512 * 1024
const IdleTime = 5 * 60 * 1000
const caches = new WeakMap<DB, Cache>()

function remove(cache: Cache, sessionID: SessionSchema.ID) {
  clearTimeout(cache.sessions.get(sessionID)?.expiry)
  cache.sessions.delete(sessionID)
}

// Call before rewriting history, inside the same SQLite connection's write transaction.
export function invalidateInstructionLedger(db: DB, sessionID: SessionSchema.ID) {
  const cache = caches.get(db)
  if (!cache) return
  const fence = cache.active.get(sessionID)
  if (fence) fence.revision++
  remove(cache, sessionID)
}

function remember(cache: Cache, sessionID: SessionSchema.ID, snapshot: Snapshot) {
  remove(cache, sessionID)
  if (snapshot.weight > EntryBudget || snapshot.after === undefined) return
  const oldest = cache.sessions.keys().next().value
  if (cache.sessions.size >= CacheCapacity && oldest !== undefined) remove(cache, oldest)
  const expiry = setTimeout(() => remove(cache, sessionID), IdleTime)
  expiry.unref()
  cache.sessions.set(sessionID, { ...snapshot, expiry })
}

const scan = Effect.fnUntraced(function* (db: DB, sessionID: SessionSchema.ID, prior?: Snapshot) {
  const canYield = !EffectDrizzleSqlite.managesTransactionsNatively(db.$client)
  let after = prior?.after
  let through: number | undefined
  let weight = prior?.weight ?? 0
  const added: Entry[] = []
  const session = eq(SessionMessageTable.session_id, sessionID)
  const synthetic = eq(SessionMessageTable.type, "synthetic")
  // A bounded seq range can otherwise make SQLite choose the index that omits type.
  while (true) {
    const rows = yield* db
      .select({
        id: sql`${SessionMessageTable.id}`.mapWith(SessionMessageTable.id),
        session_id: sql`${SessionMessageTable.session_id}`.mapWith(SessionMessageTable.session_id),
        seq: sql`${SessionMessageTable.seq}`.mapWith(SessionMessageTable.seq),
        type: sql`${SessionMessageTable.type}`.mapWith(SessionMessageTable.type),
        time_created: sql`${SessionMessageTable.time_created}`.mapWith(SessionMessageTable.time_created),
        time_updated: sql`${SessionMessageTable.time_updated}`.mapWith(SessionMessageTable.time_updated),
        data: sql`${SessionMessageTable.data}`.mapWith(SessionMessageTable.data),
      })
      .from(sql`${SessionMessageTable} indexed by session_message_session_type_seq_idx`)
      .where(
        and(
          session,
          synthetic,
          after === undefined ? undefined : gt(SessionMessageTable.seq, after),
          through === undefined ? undefined : lte(SessionMessageTable.seq, through),
        ),
      )
      .orderBy(asc(SessionMessageTable.seq))
      .limit(PageSize)
      .all()
      .pipe(Effect.orDie)
    for (const row of rows) {
      after = row.seq
      const message = yield* SessionHistory.decodeMessageRow(row)
      if (message.type !== "synthetic") continue
      const instruction = InstructionMetadata.instruction(message.metadata)
      if (!instruction) continue
      const text = instruction.retained ? "" : message.text
      weight += 128 + 2 * text.length + instruction.paths.reduce((sum, path) => sum + 32 + 2 * path.length, 0)
      added.push({ seq: row.seq, instruction, text })
    }
    if (rows.length < PageSize || (through !== undefined && after === through)) break
    if (through === undefined) {
      // Fix the upper bound before yielding so continuous appends cannot extend this scan indefinitely.
      const tail = yield* db
        .select({ seq: SessionMessageTable.seq })
        .from(SessionMessageTable)
        .where(and(session, synthetic))
        .orderBy(desc(SessionMessageTable.seq))
        .limit(1)
        .get()
        .pipe(Effect.orDie)
      through = tail?.seq
      if (through === undefined || (after !== undefined && after >= through)) break
    }
    if (canYield) yield* Effect.promise((signal) => setImmediate(undefined, { signal }))
  }
  const entries = !prior ? added : added.length === 0 ? prior.entries : [...prior.entries, ...added]
  return { after, entries, weight }
})

const dataVersion = (db: DB) =>
  db.get<{ data_version: number }>("PRAGMA data_version").pipe(
    Effect.orDie,
    Effect.map((row) => row?.data_version),
  )

const uncached = Effect.fnUntraced(function* (db: DB, sessionID: SessionSchema.ID) {
  const { entries } = yield* scan(db, sessionID)
  return referencesAt(entries, yield* SessionHistory.instructionWindow(db, sessionID))
})

export const references = Effect.fn("SessionInstructions.references")(function* (db: DB, sessionID: SessionSchema.ID) {
  const transaction = yield* Effect.serviceOption(db.$client.transactionService)
  if (Option.isSome(transaction) || EffectDrizzleSqlite.managesTransactionsNatively(db.$client))
    return yield* uncached(db, sessionID)

  const cache: Cache = caches.get(db) ?? { sessions: new Map(), active: new Map() }
  caches.set(db, cache)
  const optimistic = yield* Effect.acquireUseRelease(
    Effect.sync(() => {
      const fence = cache.active.get(sessionID) ?? { revision: 0, readers: 0 }
      fence.readers++
      cache.active.set(sessionID, fence)
      return fence
    }),
    (fence) =>
      Effect.gen(function* () {
        for (let attempt = 0; attempt < OptimisticAttempts; attempt++) {
          const version = yield* dataVersion(db)
          const revision = fence.revision
          const prior = cache.sessions.get(sessionID)
          const result = yield* scan(db, sessionID, prior?.version === version ? prior : undefined)
          const window = yield* SessionHistory.instructionWindow(db, sessionID)
          // Pages release the connection. Reject a scan crossed by a local rewrite or another connection's commit.
          const current = yield* dataVersion(db)
          if (revision !== fence.revision || version !== current) continue
          if (version !== undefined) remember(cache, sessionID, { version, ...result })
          return referencesAt(result.entries, window)
        }
      }),
    (fence) =>
      Effect.sync(() => {
        if (--fence.readers === 0) cache.active.delete(sessionID)
      }),
  )
  if (optimistic) return optimistic
  // Read the ledger and checkpoint from one snapshot without reserving the SQLite writer or populating the cache.
  return yield* db.transaction(() => uncached(db, sessionID), { behavior: "deferred" }).pipe(Effect.orDie)
})

function referencesAt(
  entries: readonly Entry[],
  window: { checkpoint: number | undefined; visible: number | undefined },
) {
  const retained = new Set<string>()
  const visible = new Set<string>()
  const active = new Set<string>()
  const legacy: Array<{ instruction: Entry["instruction"]; text: string; shown: boolean }> = []
  for (const { seq, instruction, text } of entries) {
    const shown = window.visible === undefined || seq >= window.visible
    if (instruction.retained) for (const path of instruction.paths) retained.add(path)
    if (shown) for (const path of instruction.paths) visible.add(path)
    if (window.checkpoint === undefined || seq >= window.checkpoint)
      for (const path of instruction.paths) active.add(path)
    if (!instruction.retained && !shown) legacy.push({ instruction, text, shown })
  }
  return { retained, visible, legacy, active }
}
