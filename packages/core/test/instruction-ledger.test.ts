import { expect } from "bun:test"
import { Effect } from "effect"
import { Statement } from "effect/sql"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Bus } from "@opencode/core/bus"
import { Project } from "@opencode/core/project"
import { ProjectTable } from "@opencode/core/project/sql"
import { AbsolutePath } from "@opencode/core/schema"
import { SessionEvent } from "@opencode/core/session/event"
import { references } from "@opencode/core/session/instruction-ledger"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionSchema } from "@opencode/core/session/schema"
import { SessionMessageTable, SessionTable } from "@opencode/core/session/sql"
import { recordedSql } from "./fixture/recorded-sql"
import { testEffect } from "./lib/effect"

const it = testEffect(AppNodeBuilder.build(LayerNode.group([Database.node, Bus.node, SessionProjector.node])))
const recorded = recordedSql()
const recordedIt = testEffect(AppNodeBuilder.build(Database.configuredClient(recorded.layer)))
const sessionID = SessionSchema.ID.make("ses_instruction_ledger")

const setup = Effect.gen(function* () {
  const { db } = yield* Database.Service
  yield* db
    .insert(ProjectTable)
    .values({ id: Project.ID.global, worktree: AbsolutePath.make("/project"), sandboxes: [] })
    .run()
  yield* db
    .insert(SessionTable)
    .values({
      id: sessionID,
      project_id: Project.ID.global,
      slug: "instruction-ledger-test",
      directory: "/project",
      title: "Instruction ledger",
      version: "test",
    })
    .run()
  return db
})

const append = (db: Database.Interface["db"], seq: number) =>
  db
    .insert(SessionMessageTable)
    .values({
      id: SessionMessage.ID.make("msg_ledger_" + seq),
      session_id: sessionID,
      type: "synthetic",
      seq,
      data: {
        text: "history",
        time: { created: 0 },
        metadata: { instruction: { paths: ["/project/" + seq] } },
      },
    })
    .run()

// Count payload reads, not the index-only seek that bounds a paged scan.
const payloadRead = (query: string, params: readonly unknown[]) =>
  query.includes('from "session_message"') &&
  params.includes("synthetic") &&
  query.split(" from ", 1)[0]?.includes('"data"')

recordedIt.live("reads only the appended ledger row after loading historical instructions", () =>
  Effect.gen(function* () {
    const db = yield* setup
    const read = Effect.gen(function* () {
      const mark = recorded.statements.length
      const ledger = yield* references(db, sessionID)
      const statements = recorded.statements.slice(mark).filter(({ query, params }) => payloadRead(query, params))
      const rows = yield* Effect.forEach(statements, ({ query, params }) =>
        db.$client.unsafe(query, params).values.pipe(Effect.map((rows) => rows.length)),
      )
      return { ledger, rows }
    })
    yield* db.transaction(() =>
      Effect.forEach(
        Array.from({ length: 129 }, (_, seq) => seq),
        (seq) => append(db, seq),
        { discard: true },
      ),
    )
    const first = yield* read
    expect(first.rows.reduce((sum, count) => sum + count, 0)).toBe(129)
    expect(first.rows).not.toContain(129)
    yield* append(db, 129)

    const next = yield* read

    expect(next.rows.reduce((sum, count) => sum + count, 0)).toBe(1)
    expect(next.ledger.visible).toEqual(new Set([...first.ledger.visible, "/project/129"]))
  }),
)

it.effect("drops a cached instruction when the session commits a revert across it", () =>
  Effect.gen(function* () {
    const db = yield* setup
    const bus = yield* Bus.Service
    const append = (path: string) =>
      bus.publish(SessionEvent.Synthetic, {
        sessionID,
        text: path,
        metadata: { instruction: { paths: [path], retained: true } },
      })
    yield* append("/project/keep")
    const discarded = yield* append("/project/discard")
    expect((yield* references(db, sessionID)).retained).toEqual(new Set(["/project/keep", "/project/discard"]))

    yield* bus.publish(SessionEvent.RevertEvent.Committed, { sessionID, to: SessionMessage.ID.fromEvent(discarded.id) })

    expect((yield* references(db, sessionID)).retained).toEqual(new Set(["/project/keep"]))
  }),
)

it.live("returns a consistent ledger when the data version changes on every page", () =>
  Effect.gen(function* () {
    const db = yield* setup
    const sequence = Array.from({ length: 129 }, (_, seq) => seq)
    yield* db.transaction(() => Effect.forEach(sequence, (seq) => append(db, seq), { discard: true }))
    let version = 0
    let checks = 0

    const result = yield* references(db, sessionID).pipe(
      Effect.provideService(Statement.CurrentTransformer, (statement, sql) => {
        const [query, params] = statement.compile()
        if (payloadRead(query, params)) version++
        if (query !== "PRAGMA data_version") return Effect.succeed(statement)
        // Trip on the first check beyond the retry budget instead of hanging on the old loop.
        if (++checks > 4) return Effect.die(new Error("Ledger exceeded its optimistic read budget"))
        return Effect.succeed(sql`SELECT ${version} AS data_version`)
      }),
    )

    expect(result.visible).toEqual(new Set(sequence.map((seq) => "/project/" + seq)))
    expect({ checks, pages: version }).toEqual({ checks: 4, pages: 6 })
  }),
)
