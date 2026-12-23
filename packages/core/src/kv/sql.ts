import { sql } from "drizzle-orm"
import { index, sqliteTable, text } from "drizzle-orm/sqlite-core"
import { Timestamps } from "../database/schema.sql.js"
import type { KV } from "../kv.js"

export const NativeAdmissionKV = {
  prefix: "native-subagent:",
  predicate: sql`key >= 'native-subagent:' AND key < 'native-subagent;' AND json_valid(value)`,
  status: sql<string>`json_extract(value, '$.status')`,
  parent: sql<string>`json_extract(value, '$.parentSessionID')`,
  child: sql<string>`json_extract(value, '$.childSessionID')`,
  generation: sql<string>`json_extract(value, '$.generation')`,
} as const

export const KVTable = sqliteTable(
  "kv",
  {
    key: text().primaryKey(),
    value: text({ mode: "json" }).$type<KV.Value>().notNull(),
    ...Timestamps,
  },
  (table) => [
    index("kv_native_admission_status_idx")
      .on(NativeAdmissionKV.status, table.key, NativeAdmissionKV.child)
      .where(NativeAdmissionKV.predicate),
    index("kv_native_admission_parent_idx")
      .on(NativeAdmissionKV.parent, table.key, NativeAdmissionKV.status)
      .where(NativeAdmissionKV.predicate),
    index("kv_native_admission_child_idx")
      .on(NativeAdmissionKV.child, NativeAdmissionKV.generation, table.key)
      .where(NativeAdmissionKV.predicate),
  ],
)
