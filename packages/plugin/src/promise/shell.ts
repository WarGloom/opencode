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

export interface ShellTrackInput {
  readonly id: string
  readonly sessionID: string
  readonly label: string
  readonly location?: { readonly directory?: string | undefined } | undefined
}

/**
 * Shell commands of a Location. They run in the process daemon when it is available, so they outlive a planned server
 * restart; `metadata` comes back on every read. `get`, `output` and `remove` wait for the daemon's inventory after a
 * restart, so a not-found error means that the command is gone. `track` opts an existing command into the owning
 * session's native job lifecycle using only the safe `label`, and `remove` releases that hold quietly.
 */
export interface ShellDomain extends Pick<OpenCodeClient["shell"], "create" | "get" | "output" | "remove"> {
  readonly hook: Hooks<ShellHooks>
  readonly track: (input: ShellTrackInput) => Promise<void>
}
