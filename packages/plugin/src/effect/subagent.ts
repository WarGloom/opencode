import type { Effect } from "effect"
import type { SessionMessage } from "@opencode/schema/session-message"
import type { AcceptSkillsInput, PrepareInput, Receipt, ReconcileInput, RecoveryWork, RunRef, StartInput, SteerInput, SteerResult, Target, WaitInput, WaitResult } from "../subagent.js"

/** Native, plugin-scoped subagent admission. Experimental. */
export interface SubagentDomain {
  readonly prepare: (input: PrepareInput) => Effect.Effect<Receipt, unknown>
  /** Accepts the whole skill batch for the prepared child under the parent's authority. */
  readonly acceptSkills: (input: AcceptSkillsInput) => Effect.Effect<readonly SessionMessage.SkillActivation[], unknown>
  readonly start: (input: StartInput) => Effect.Effect<Receipt, unknown>
  readonly steer: (input: SteerInput) => Effect.Effect<SteerResult, unknown>
  readonly get: (input: Target) => Effect.Effect<Receipt | undefined, unknown>
  readonly wait: (input: WaitInput) => Effect.Effect<WaitResult, unknown>
  readonly cancel: (input: Target) => Effect.Effect<Receipt, unknown>
  /** Lists durable receipts without resuming recovered work. */
  readonly reconcile: (input?: ReconcileInput) => Effect.Effect<readonly Receipt[], unknown>
  /** Acknowledge restored permits, instructions and MCP for one recovered generation. */
  readonly ready: (input: { readonly run: RunRef }) => Effect.Effect<Receipt, unknown>
  /** Read active generations and outstanding reports without resuming work. */
  readonly recoveryWork?: () => Effect.Effect<RecoveryWork>
}
