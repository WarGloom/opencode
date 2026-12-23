import type { DatabaseMigration } from "../migration.js"

const migration: DatabaseMigration.Migration = {
  id: "20261223072809_native_admission_lookup",
  statements: [
    `CREATE INDEX \`kv_native_admission_status_idx\` ON \`kv\` (json_extract(value, '$.status'),\`key\`,json_extract(value, '$.childSessionID')) WHERE key >= 'native-subagent:' AND key < 'native-subagent;' AND json_valid(value);`,
    `CREATE INDEX \`kv_native_admission_parent_idx\` ON \`kv\` (json_extract(value, '$.parentSessionID'),\`key\`,json_extract(value, '$.status')) WHERE key >= 'native-subagent:' AND key < 'native-subagent;' AND json_valid(value);`,
    `CREATE INDEX \`kv_native_admission_child_idx\` ON \`kv\` (json_extract(value, '$.childSessionID'),json_extract(value, '$.generation'),\`key\`) WHERE key >= 'native-subagent:' AND key < 'native-subagent;' AND json_valid(value);`,
    `CREATE INDEX \`session_child_preparation_unresolved_idx\` ON \`session_child_preparation\` (\`admission_id\`) WHERE status = 'prepared';`,
  ],
}

export default migration
