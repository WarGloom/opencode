import type { SessionMessage } from "@opencode/schema/session-message"
import type { AcceptSkillsInput, PrepareInput, Receipt, ReconcileInput, RecoveryWork, RunRef, StartInput, SteerInput, SteerResult, Target, WaitInput, WaitResult } from "../subagent.js"

/** Native, plugin-scoped subagent admission. Experimental. */
export interface SubagentDomain {
  readonly prepare: (input: PrepareInput, options?: { readonly signal?: AbortSignal }) => Promise<Receipt>
  readonly acceptSkills: (input: AcceptSkillsInput, options?: { readonly signal?: AbortSignal }) => Promise<readonly SessionMessage.SkillActivation[]>
  readonly start: (input: StartInput, options?: { readonly signal?: AbortSignal }) => Promise<Receipt>
  readonly steer: (input: SteerInput, options?: { readonly signal?: AbortSignal }) => Promise<SteerResult>
  readonly get: (input: Target) => Promise<Receipt | undefined>
  readonly wait: (input: WaitInput, options?: { readonly signal?: AbortSignal }) => Promise<WaitResult>
  readonly cancel: (input: Target) => Promise<Receipt>
  readonly reconcile: (input?: ReconcileInput) => Promise<readonly Receipt[]>
  /** Call only after restoring occupied permits and child instructions/MCP. */
  readonly ready: (input: { readonly run: RunRef }) => Promise<Receipt>
  /** Read active generations and outstanding reports without resuming work. */
  readonly recoveryWork?: () => Promise<RecoveryWork>
}
