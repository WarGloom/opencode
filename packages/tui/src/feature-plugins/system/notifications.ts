import { Plugin } from "@opencode/plugin/tui"
import type { OpenCodeEvent } from "@opencode/client"
import type { AttentionSoundName } from "@opencode/plugin/tui/context"
import { normalizeModelVariant } from "../../model-preference"
import { formatContextUsage } from "../../util/session"

const ASTRA_SOFT_LIMIT = 250_000
type Step = Extract<OpenCodeEvent, { type: "session.step.started" }>["data"]
type ExecutionUsage = { readonly seq: number; readonly step?: Step; readonly input?: number }

function notify(
  context: Plugin.Context,
  sessionID: string | undefined,
  message: string,
  sound: AttentionSoundName,
  title?: string,
) {
  const session = sessionID ? context.data.session.get(sessionID) : undefined
  const isSubagent = session?.parentID !== undefined
  void context.attention.notify({
    title: title ?? session?.title,
    message,
    notification: isSubagent ? false : { when: "blurred" },
    sound: { name: sound, when: "always" },
  })
}

// Only direct children: a grandchild reports to its own parent, so waiting on it could mean no sound at all. Running
// shells don't count, or a session with a dev server running would never play one.
function hasRunningChild(context: Plugin.Context, sessionID: string) {
  return context.data.session
    .family(sessionID)
    .some(
      (child) =>
        child !== sessionID &&
        context.data.session.get(child)?.parentID === sessionID &&
        context.data.session.status(child) === "running",
    )
}

export default Plugin.define({
  id: "opencode.notifications",
  setup(context) {
    const errored = new Set<string>()
    const terminal = new Set<string>()
    const forms = new Set<string>()
    const permissions = new Set<string>()
    const usage = new Map<string, ExecutionUsage>()
    const reminded = new Set<string>()
    let focused = true
    const focus = () => (focused = true)
    const blur = () => (focused = false)
    context.renderer.on("focus", focus)
    context.renderer.on("blur", blur)

    const resetContext = (sessionID: string, seq: number) => {
      const current = usage.get(sessionID)
      if (current && seq > current.seq) usage.set(sessionID, { seq })
    }

    const started = (sessionID: string) => {
      errored.delete(sessionID)
      terminal.delete(sessionID)
    }
    const ended = (sessionID: string) => {
      if (terminal.has(sessionID)) return
      terminal.add(sessionID)
      if (errored.has(sessionID)) {
        errored.delete(sessionID)
        return
      }
      const session = context.data.session.get(sessionID)
      notify(context, sessionID, "Session done", session?.parentID ? "subagent_done" : "done")
    }

    const dispose = [
      context.data.on("form.created", (event) => {
        if (forms.has(event.data.form.id)) return
        forms.add(event.data.form.id)
        notify(context, event.data.form.sessionID, "Input needs response", "question", event.data.form.title)
      }),
      context.data.on("form.replied", (event) => forms.delete(event.data.id)),
      context.data.on("form.cancelled", (event) => forms.delete(event.data.id)),
      context.data.on("permission.asked", (event) => {
        if (permissions.has(event.data.id)) return
        permissions.add(event.data.id)
        notify(context, event.data.sessionID, "Permission needs input", "permission")
      }),
      context.data.on("permission.replied", (event) => permissions.delete(event.data.requestID)),
      context.data.on("server.connected", () => usage.clear()),
      context.data.on("session.execution.started", (event) => {
        const { sessionID } = event.data
        started(sessionID)
        usage.set(sessionID, { seq: event.durable.seq })
      }),
      context.data.on("session.step.started", (event) => {
        const current = usage.get(event.data.sessionID)
        if (!current || event.durable.seq <= current.seq) return
        usage.set(event.data.sessionID, { seq: event.durable.seq, step: event.data })
      }),
      context.data.on("session.step.ended", (event) => {
        const { sessionID, assistantMessageID, tokens } = event.data
        const current = usage.get(sessionID)
        if (current?.step?.assistantMessageID !== assistantMessageID || event.durable.seq <= current.seq) return
        const input = tokens.input + tokens.cache.read + tokens.cache.write
        usage.set(sessionID, { seq: event.durable.seq, step: current.step, input })
      }),
      context.data.on("session.step.failed", (event) => {
        const current = usage.get(event.data.sessionID)
        if (current && event.durable.seq > current.seq) usage.set(event.data.sessionID, { seq: event.durable.seq })
      }),
      context.data.on("session.compaction.ended", (event) => {
        reminded.delete(event.data.sessionID)
        resetContext(event.data.sessionID, event.durable.seq)
      }),
      context.data.on("session.revert.committed", (event) => resetContext(event.data.sessionID, event.durable.seq)),
      context.data.on("session.deleted", (event) => {
        usage.delete(event.data.sessionID)
        reminded.delete(event.data.sessionID)
      }),
      context.data.on("session.execution.succeeded", (event) => {
        const { sessionID } = event.data
        const current = usage.get(sessionID)
        if (current && event.durable.seq > current.seq) usage.delete(sessionID)
        // A running subagent's report wakes the session again, so it isn't done yet. Subagent sounds stay as they were.
        const session = context.data.session.get(sessionID)
        if (!session?.parentID && hasRunningChild(context, sessionID)) return
        ended(sessionID)

        if (!current || event.durable.seq <= current.seq || reminded.has(sessionID)) return
        const { input, step } = current
        if (input === undefined || input < ASTRA_SOFT_LIMIT) return
        if (step?.model.providerID !== "openai" || step.model.id !== "gpt-6.3-astra") return
        const route = context.ui.router.current()
        if (!focused || route.type !== "session" || route.sessionID !== sessionID || !session || session.parentID)
          return
        const selected = context.ui.model.current()
        if (
          selected?.providerID !== step.model.providerID ||
          selected.modelID !== step.model.id ||
          normalizeModelVariant(selected.variant) !== normalizeModelVariant(step.model.variant)
        )
          return
        if (
          context.data.session
            .family(sessionID)
            .some((id) => id !== sessionID && context.data.session.status(id) === "running")
        )
          return
        if (context.data.job.list(sessionID).some((job) => job.kind === "subagent" && job.status === "running")) return

        reminded.add(sessionID)
        context.ui.toast.show({
          sessionID,
          title: "Large Astra context",
          message: `${formatContextUsage(input)} input tokens. Run /compact before continuing if you no longer need the full history.`,
          variant: "info",
        })
      }),
      context.data.on("session.execution.interrupted", (event) => {
        usage.delete(event.data.sessionID)
        ended(event.data.sessionID)
      }),
      context.data.on("session.execution.failed", (event) => {
        const sessionID = event.data.sessionID
        usage.delete(sessionID)
        if (terminal.has(sessionID)) return
        if (errored.has(sessionID)) {
          ended(sessionID)
          return
        }
        errored.add(sessionID)
        if (!["provider.free-limit", "provider.go-limit", "provider.go-access"].includes(event.data.error.type)) {
          notify(context, sessionID, event.data.error.message, "error")
          context.ui.toast.show({
            sessionID,
            title: "Session failed",
            message: event.data.error.message,
            variant: "error",
          })
        }
        ended(sessionID)
      }),
    ]

    return () => {
      context.renderer.off("focus", focus)
      context.renderer.off("blur", blur)
      dispose.reverse().forEach((cleanup) => cleanup())
    }
  },
})
