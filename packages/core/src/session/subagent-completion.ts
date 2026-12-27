export * as SubagentCompletion from "./subagent-completion.js"

import { Effect } from "effect"
import { BackgroundResult } from "./background-result.js"
import type { Job } from "../job.js"
import type { SessionBackground } from "./background.js"
import type { SessionMessage } from "./message.js"
import type { SessionSchema } from "./schema.js"

export const NO_TEXT = "Subagent completed without a text response."

export const withUnreportedAnswers = (notice: string, answers?: string) =>
  answers ? `${notice}\n\nUnreported answers:\n${answers}` : notice

export type RunningBackgroundItem = SessionBackground.OutstandingItem

/** A Session handle narrow enough for both Session.Service and SessionExecution to deliver a report. */
export interface SyntheticSession<E = never> {
  readonly report: (input: {
    readonly id?: SessionMessage.ID
    readonly sessionID: SessionSchema.ID
    readonly text: string
    readonly description?: string
    readonly metadata?: SessionSchema.Metadata
    readonly resume?: boolean
    readonly grouped?: boolean
  }) => Effect.Effect<unknown, E>
}

/** Joins assistant text in order with a blank line, or returns the supplied fallback (default: NO_TEXT). */
export function texts(messages: ReadonlyArray<SessionMessage.Info>, fallback = NO_TEXT) {
  return (
    messages
      .flatMap((message) =>
        message.type === "assistant"
          ? message.content
              .filter((part) => part.type === "text")
              .map((part) => part.text)
              .filter((text) => text.length > 0)
          : [],
      )
      .join("\n\n") || fallback
  )
}

/** `value` on one line, with runs of whitespace collapsed. */
export const clean = (value: string) => value.replace(/\s+/g, " ").trim()

/** `value` cut to at most `max` characters, ending with an ellipsis when cut, never splitting a surrogate pair. */
export const truncate = (value: string, max: number) => {
  const chars = Array.from(value)
  return chars.length <= max ? value : `${chars.slice(0, max - 1).join("")}…`
}

/** Tells the sender which admitted prompts the child never read, so it can send them again. */
export function undelivered(prompts: ReadonlyArray<{ readonly id: string; readonly text: string }>): string {
  return [
    `Not delivered: the subagent ended before it read ${prompts.length === 1 ? "this prompt" : "these prompts"}. Send again if still needed.`,
    ...prompts.map((prompt) => `- ${prompt.id}: ${clean(prompt.text).slice(0, 160)}`),
  ].join("\n")
}
/** One running background item as a list line, naming the session it runs in when that is not `owner`. */
export function line(item: RunningBackgroundItem, owner: SessionSchema.ID) {
  const location = item.sessionID !== owner ? `, in ${item.sessionID}` : ""
  if (item.kind === "codemode") return `- Code Mode script (${item.jobID}${location})`
  if (item.kind === "shell") return `- shell (${item.shellID}${location}): ${clean(item.command)}`
  if (item.kind === "image") return `- image (${item.model}${location}): ${item.path}`
  if (item.kind === "video") return `- video (${item.path}${location})`
  return `- subagent (${item.agent}, sessionID: ${item.childSessionID}): ${clean(item.description)}`
}

export const deliver = Effect.fnUntraced(function* <E>(
  sessions: SyntheticSession<E>,
  jobs: Pick<Job.Interface, "completeBackground"> &
    Partial<Pick<Job.Interface, "finishCompletionMember" | "completionMember">>,
  input: Pick<Job.Info, "status" | "output" | "error" | "notificationID"> & {
    recovery: Extract<Job.Recovery, { kind: "subagent" }>
    unreportedAnswers?: string
  },
) {
  if (input.status === "running") return false
  const recovery = input.recovery
  if (recovery.completion === "none") {
    if (input.notificationID) yield* jobs.completeBackground(input.notificationID)
    return false
  }
  const body =
    input.status === "completed"
      ? (input.output ?? NO_TEXT)
      : input.status === "error"
        ? (input.error ?? "Subagent failed")
        : (input.output ?? input.error ?? "Subagent cancelled")
  const run = recovery.completionMember?.run ?? input.notificationID
  const group =
    (run && jobs.completionMember
      ? yield* jobs.completionMember(recovery.parentSessionID, recovery.childSessionID, run)
      : undefined) ?? recovery.completionMember
  const notice = {
    ...(input.notificationID ? { id: input.notificationID } : {}),
    sessionID: recovery.parentSessionID,
    description: recovery.description,
    ...(group ? { resume: false, grouped: true } : {}),
    text: BackgroundResult.render(
      `kind="subagent" sessionID="${recovery.childSessionID}" state="${input.status}" description="${recovery.description}"`,
      input.status === "completed" ? body : withUnreportedAnswers(body, input.unreportedAnswers),
    ),
    metadata: {
      source: "subagent",
      childID: recovery.childSessionID,
      agent: recovery.agent,
      state: input.status,
      ...(group && !group.bypass
        ? { completionGroup: group.name, completionOrder: group.order }
        : {}),
    },
  }
  yield* sessions.report(notice)
  const wake =
    !group ||
    (yield* jobs.finishCompletionMember?.(recovery.parentSessionID, group, input.status !== "completed") ??
      Effect.succeed(true))
  if (wake && group) yield* sessions.report({ ...notice, resume: true })
  if (input.notificationID) yield* jobs.completeBackground(input.notificationID)
  return wake
})
