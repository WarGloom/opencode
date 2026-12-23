import { and, eq, isNotNull, isNull, or, sql, type SQL } from "drizzle-orm"
import type { Session } from "@opencode/schema/session"
import type { Workspace } from "@opencode/schema/workspace"
import type { Database } from "../database/database.js"
import { ProjectTable } from "../project/sql.js"
import { SessionSide } from "./side.js"
import { SessionTable } from "./sql.js"

/** Which sessions a list or a message search covers. */
export type ListScope = Omit<Session.ListFilter, "order"> & { readonly workspaceID?: Workspace.ID }

export function listConditions(db: Database.Interface["db"], input: ListScope) {
  // Only forks can be side threads, so short-circuit before inspecting metadata JSON.
  const conditions: SQL[] = [
    sql`(${SessionTable.fork_session_id} IS NULL OR ${SessionTable.metadata} IS NULL OR json_type(${SessionTable.metadata}, ${SessionSide.METADATA_PATH}) IS NOT 'true')`,
  ]
  if (input.directory !== undefined) conditions.push(eq(SessionTable.directory, input.directory))
  if (input.workspaceID) conditions.push(eq(SessionTable.workspace_id, input.workspaceID))
  if (input.project !== undefined) conditions.push(eq(SessionTable.project_id, input.project))
  if (input.project !== undefined && input.subpath !== undefined) {
    const exact = eq(SessionTable.path, input.subpath)
    // V1 could leave path unset. Only the project's own directory proves that such a row is at the root.
    const root =
      input.subpath === ""
        ? db.select({ worktree: ProjectTable.worktree }).from(ProjectTable).where(eq(ProjectTable.id, input.project))
        : undefined
    conditions.push(root ? or(exact, and(isNull(SessionTable.path), eq(SessionTable.directory, root)))! : exact)
  }
  if (input.search) conditions.push(sql`${SessionTable.title} GLOB ${titlePattern(input.search)}`)
  if (input.parentID !== undefined)
    conditions.push(
      input.parentID === null ? isNull(SessionTable.parent_id) : eq(SessionTable.parent_id, input.parentID),
    )
  if (input.archived !== undefined)
    conditions.push(input.archived ? isNotNull(SessionTable.time_archived) : isNull(SessionTable.time_archived))
  return conditions
}

// SQLite's LIKE folds case for ASCII only, and none of our drivers (bun, node, Durable Objects) ships ICU or lets us
// register a lowercase function everywhere. GLOB is case-sensitive but supports character classes, so each cased
// letter becomes a class of its single-character case forms ("т" -> "[тТ]"). The LIKE wildcards % and _ keep their
// meaning, and GLOB metacharacters are wrapped in a class so they stay literal as they were under LIKE.
function titlePattern(search: string) {
  const chars = Array.from(search, (char) => {
    if (char === "%") return "*"
    if (char === "_") return "?"
    const cases = new Set(
      [char, char.toLowerCase(), char.toUpperCase()].filter((form) => Array.from(form).length === 1),
    )
    if (cases.size > 1) return `[${[...cases].join("")}]`
    return "*?[".includes(char) ? `[${char}]` : char
  })
  return `*${chars.join("")}*`
}
