import { and, asc, eq } from "drizzle-orm"
import { Effect } from "effect"
import type { Database } from "../database/database.js"
import { SessionHistory } from "./history.js"
import { InstructionMetadata } from "./instruction-metadata.js"
import type { SessionMessage } from "./message.js"
import type { SessionSchema } from "./schema.js"
import { SessionMessageTable } from "./sql.js"

export const references = Effect.fn("SessionInstructions.references")(function* (
  db: Database.Interface["db"],
  sessionID: SessionSchema.ID,
) {
  const rows = yield* db
    .select()
    .from(SessionMessageTable)
    .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.type, "synthetic")))
    .orderBy(asc(SessionMessageTable.seq))
    .all()
    .pipe(Effect.orDie)
  const start = yield* SessionHistory.visibleStart(db, sessionID)
  const messages = yield* Effect.forEach(rows, (row) =>
    SessionHistory.decodeMessageRow(row).pipe(Effect.map((message) => ({ seq: row.seq, message }))),
  )
  const entries = messages.flatMap((entry) => {
    if (entry.message.type !== "synthetic") return []
    const instruction = InstructionMetadata.instruction(entry.message.metadata)
    if (!instruction) return []
    return [{ instruction, text: entry.message.text, shown: start === undefined || entry.seq >= start }]
  })
  return {
    retained: new Set(entries.flatMap((entry) => (entry.instruction.retained ? entry.instruction.paths : []))),
    visible: new Set(entries.flatMap((entry) => (entry.shown ? entry.instruction.paths : []))),
    legacy: entries.filter((entry) => !entry.instruction.retained && !entry.shown),
  }
})

export const previouslyInjected = Effect.fn("SessionInstructions.previouslyInjected")(function* (
  db: Database.Interface["db"],
  sessionID: SessionSchema.ID,
) {
  const history = yield* SessionHistory.synthetics(db, sessionID)
  return new Set(
    history
      .filter((message): message is SessionMessage.Synthetic => message.type === "synthetic")
      .flatMap((message) => InstructionMetadata.instruction(message.metadata)?.paths ?? []),
  )
})
