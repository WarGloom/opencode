import { describe, expect } from "bun:test"
import path from "node:path"
import { Context, Effect, Exit, Fiber, Layer } from "effect"
import { Database } from "@opencode/core/database/database"
import { SessionSearch } from "@opencode/core/session/search"
import { SessionSearchIndex } from "@opencode/core/session/search-index"
import { SessionSearchRunner } from "@opencode/core/session/search-runner"
import { Global } from "@opencode/util/global"
import { sql } from "drizzle-orm"
import { tmpdirScoped } from "./fixture/tmpdir"
import { it } from "./lib/effect"

const setup = Effect.gen(function* () {
  const file = path.join((yield* tmpdirScoped()).path, "search.db")
  const context = yield* Layer.build(
    SessionSearch.layer.pipe(Layer.provideMerge(Database.layer({ path: file })), Layer.provide(Global.layerWith({}))),
  )
  const db = Context.get(context, Database.Service).db
  yield* db.run(
    sql`INSERT INTO project (id, worktree, sandboxes, time_created, time_updated) VALUES ('global', '/project', '[]', 1, 1)`,
  )
  for (const [index, text] of ["walrus migration", "walrus notes", "other"].entries()) {
    yield* db.run(sql`
      INSERT INTO session_v2 (id, project_id, slug, directory, title, version, time_created, time_updated)
      VALUES (${`ses_${index}`}, 'global', ${`s${index}`}, '/project', ${text}, 'test', 1, ${index})
    `)
    yield* db.run(sql`
      INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
      VALUES (${`msg_${index}`}, ${`ses_${index}`}, 'user', 1, 1, 1, ${JSON.stringify({ text, time: { created: 1 } })})
    `)
  }
  yield* SessionSearchIndex.ensure(db)
  while (!(yield* SessionSearchIndex.buildChunk(db)).done) {}
  return { file, db, search: Context.get(context, SessionSearch.Service) }
})

const missing = new URL("./missing-search-worker.js", import.meta.url)

describe("SessionSearchRunner", () => {
  it.live("answers from a worker exactly as the main thread does", () =>
    Effect.gen(function* () {
      const { file, db, search } = yield* setup
      const runner = yield* SessionSearchRunner.make(file)
      const sessions = yield* SessionSearch.runQuery(db, "sessions", { query: "walrus migration" })
      expect(sessions.items).toHaveLength(1)
      expect(yield* runner.run("sessions", { query: "walrus migration" })).toEqual({ _tag: "Done", output: sessions })
      expect(yield* search.search({ query: "walrus migration" })).toEqual(sessions)

      const messages = yield* SessionSearch.runQuery(db, "messages", { query: "walrus" })
      expect(messages.map((hit) => hit.sessionID as string)).toEqual(["ses_1", "ses_0"])
      expect(yield* runner.run("messages", { query: "walrus" })).toEqual({ _tag: "Done", output: messages })
    }),
  )

  it.live("sees messages written after its connection opened, and a missing index", () =>
    Effect.gen(function* () {
      const { file, db } = yield* setup
      const runner = yield* SessionSearchRunner.make(file)
      expect(yield* runner.run("messages", { query: "narwhal" })).toEqual({ _tag: "Done", output: [] })
      yield* db.run(sql`UPDATE session_message SET data = json_set(data, '$.text', 'narwhal') WHERE id = 'msg_2'`)
      expect(yield* runner.run("messages", { query: "narwhal" })).toMatchObject({ output: [{ messageID: "msg_2" }] })
      yield* db.run("DROP TABLE session_search")
      expect(yield* runner.run("messages", { query: "narwhal" })).toMatchObject({ _tag: "IndexUnavailable" })
    }),
  )

  it.live("is unavailable without a file, or when the worker or the database cannot be opened", () =>
    Effect.gen(function* () {
      const { file } = yield* setup
      const attempts = [
        SessionSearchRunner.make(undefined),
        SessionSearchRunner.make(file, { url: missing }),
        SessionSearchRunner.make(`${file}.missing`),
      ]
      for (const attempt of attempts) {
        const error = yield* (yield* attempt).run("messages", { query: "walrus" }).pipe(Effect.flip)
        expect(error._tag).toBe("SessionSearch.WorkerUnavailableError")
      }
    }),
  )

  it.live("stops an interrupted query without holding up the next one", () =>
    Effect.gen(function* () {
      const { file } = yield* setup
      const runner = yield* SessionSearchRunner.make(file)
      // More interruptions than there are workers, so a worker that kept its slot would block the last search.
      for (const _ of Array.from({ length: 5 })) {
        const older = yield* runner
          .run("messages", { query: "walrus" })
          .pipe(Effect.forkChild({ startImmediately: true }))
        yield* Fiber.interrupt(older)
        expect(Exit.hasInterrupts(yield* Fiber.await(older))).toBe(true)
      }
      expect(yield* runner.run("messages", { query: "migration" })).toMatchObject({ output: [{ sessionID: "ses_0" }] })
    }),
  )
})
