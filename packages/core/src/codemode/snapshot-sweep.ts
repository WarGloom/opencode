export * as CodeModeSnapshotSweep from "./snapshot-sweep.js"

import { sql } from "drizzle-orm"
import { Duration, Effect, Layer, Schedule } from "effect"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { Database } from "../database/database.js"
import { EnvironmentHost } from "../environment/host.js"
import { Flag } from "../flag.js"
import { JobTable } from "../job/sql.js"
import { SessionMessageTable, SessionPartTable, SessionTable } from "../session/sql.js"
import { CodeModeSnapshotFile } from "./snapshot-file.js"
import { CodeModeSnapshots } from "./snapshots.js"

/**
 * The run IDs a snapshot still belongs to: an execute call whose part is running, and a Code Mode job that has not
 * settled. A backgrounded script's call is completed, so its job row is the only reference left. A job's ID is its
 * script's run ID, so the snapshot is named after the job.
 */
const keep = Effect.fn("CodeModeSnapshotSweep.keep")(function* (db: Database.Interface["db"]) {
  const claimed = yield* db
    .all<{ readonly id: string }>(sql`SELECT id FROM ${SessionTable} WHERE time_suspended IS NOT NULL`)
    .pipe(Effect.orDie)
  const jobs = db
    .all<{
      readonly id: string
      readonly session_id: string
    }>(sql`SELECT id, session_id FROM ${JobTable} WHERE kind = 'codemode' AND status = 'running'`)
    .pipe(Effect.orDie)
  const before = yield* jobs
  const runs = new Set(before.map((row) => row.id))
  const sessions = new Set([...claimed.map((row) => row.id), ...before.map((row) => row.session_id)])
  yield* Effect.forEach(
    sessions,
    (sessionID) =>
      Effect.gen(function* () {
        let cursor: number | undefined
        while (true) {
          const rows = yield* db
            .all<{ readonly seq: number | null; readonly runID: unknown }>(
              sql`
        WITH page AS MATERIALIZED (
          SELECT id, seq, data FROM ${SessionMessageTable} INDEXED BY session_message_session_type_seq_idx
          WHERE session_id = ${sessionID} AND type = 'assistant'
            ${cursor === undefined ? sql`` : sql`AND seq > ${cursor}`}
          ORDER BY seq LIMIT 16
        ), unfinished AS MATERIALIZED (
          SELECT id, data FROM page WHERE json_extract(data, '$.time.completed') IS NULL
        )
        SELECT max(seq) AS seq, NULL AS runID FROM page
        UNION ALL
        SELECT NULL, json_extract(part.data, '$.state.data.runID')
          FROM unfinished CROSS JOIN ${SessionPartTable} AS part ON part.message_id = unfinished.id
        WHERE part.type = 'tool' AND json_extract(part.data, '$.state.status') = 'running'
        UNION ALL
        SELECT NULL, json_extract(content.value, '$.state.data.runID')
        FROM unfinished, json_each(unfinished.data, '$.content') AS content
        WHERE json_extract(content.value, '$.type') = 'tool'
          AND json_extract(content.value, '$.state.status') = 'running'
      `,
            )
            .pipe(Effect.orDie)
          const next = rows.find((row) => row.seq !== null)?.seq
          if (next == null) return
          for (const row of rows) if (typeof row.runID === "string") runs.add(row.runID)
          cursor = next
          yield* Effect.sleep("1 millis")
        }
      }),
    { discard: true },
  )
  // A script may move from an unfinished message to a running job between pages.
  for (const row of yield* jobs) runs.add(row.id)
  return runs
})

/** Deletes snapshots no running call or job refers to, and stale temporary files. Only with full Code Mode on. */
export const sweep = Effect.fn("CodeModeSnapshotSweep.sweep")(function* () {
  if (!(yield* Flag.enabled("full_codemode"))) return
  const database = yield* Database.Service
  const db = database.db
  const store = yield* CodeModeSnapshots.Service
  yield* store.sweep({ keep: keep(db) })
})

/** Boots one sweep and repeats it hourly, like the shell-output cleanup. */
export const node = makeLocationNode({
  name: "codemode-snapshot-sweep",
  layer: Layer.effectDiscard(
    Effect.gen(function* () {
      // Runtimes without a local execution plane (such as workerd) have no cache directory to sweep and must not hold
      // an idle periodic timer open.
      const host = yield* EnvironmentHost.Service
      if (!host.available) return
      yield* sweep().pipe(
        // A database or filesystem defect must not take the cleanup fiber down for good.
        Effect.catchDefect((defect) => Effect.logWarning("failed to sweep Code Mode snapshots", { defect })),
        Effect.repeat(Schedule.spaced(Duration.hours(1))),
        Effect.forkScoped,
      )
    }),
  ),
  deps: [Flag.node, Database.node, CodeModeSnapshotFile.node, EnvironmentHost.node],
})
