import type { DatabaseMigration } from "../migration.js"

// The plugin ID is encoded as UTF-16 hex by PluginHost.storage.
const archive = "plugin:006f0068002d006d0079002d006f00700065006e006100670065006e0074:background-task-archive"
const archiveRange = `key >= '${archive}/' AND key < '${archive}0'`
const childID = "CASE WHEN json_valid(value) THEN json_extract(value, '$.sessionId') END"
const newChildID = "CASE WHEN json_valid(NEW.value) THEN json_extract(NEW.value, '$.sessionId') END"

const migration: DatabaseMigration.Migration = {
  id: "20261223120000_omo_task_archive_cleanup",
  statements: [
    `CREATE INDEX kv_omo_task_archive_child_idx ON kv (${childID}) WHERE ${archiveRange}`,
    `DELETE FROM kv WHERE ${archiveRange} AND ${childID} IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM session_v2 WHERE id = ${childID})`,
    `CREATE TRIGGER session_omo_task_archive_delete AFTER DELETE ON session_v2 BEGIN
      DELETE FROM kv WHERE ${archiveRange} AND ${childID} = OLD.id;
    END`,
    // Archive writes use KV.move. A late move must not recreate a deleted child's record.
    `CREATE TRIGGER kv_omo_task_archive_move AFTER UPDATE OF key ON kv
      WHEN NEW.key >= '${archive}/' AND NEW.key < '${archive}0' AND ${newChildID} IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM session_v2 WHERE id = ${newChildID})
    BEGIN
      DELETE FROM kv WHERE key = NEW.key;
    END`,
  ],
}

export default migration

