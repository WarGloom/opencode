import type { OpenCodeClient } from "@opencode/client"
import type { Hooks } from "./registration.js"

export interface ShellCreateBefore {
  command: string
  cwd: string
  timeout: number
  shell: string
  env: Record<string, string | undefined>
}

export interface ShellHooks {
  readonly "create.before": ShellCreateBefore
}

/**
 * Shell commands of a Location. They run in the process daemon when it is available, so they outlive a planned server
 * restart; `metadata` comes back on every read. `get`, `output` and `remove` wait for the daemon's inventory after a
 * restart, so a not-found error means that the command is gone.
 */
export interface ShellDomain extends Pick<OpenCodeClient["shell"], "create" | "get" | "output" | "remove"> {
  readonly hook: Hooks<ShellHooks>
}
