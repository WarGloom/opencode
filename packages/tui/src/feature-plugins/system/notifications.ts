import { Plugin } from "@opencode/plugin/tui"
import type { OpenCodeEvent } from "@opencode/client"
import type { AttentionSoundName } from "@opencode/plugin/tui/context"
import { isFallbackTitle } from "@opencode/util/session-title-fallback"
import { win32 } from "node:path"
import stripAnsi from "strip-ansi"
import { normalizeModelVariant } from "../../model-preference"
import { truncateWidth } from "../../util/locale"
import { formatContextUsage } from "../../util/session"

const ASTRA_SOFT_LIMIT = 250_000
type Step = Extract<OpenCodeEvent, { type: "session.step.started" }>["data"]
type ExecutionUsage = { readonly seq: number; readonly step?: Step; readonly input?: number }
type ExecutionEnd = Extract<OpenCodeEvent, { type: `session.execution.${"succeeded" | "interrupted" | "failed"}` }>

function label(value: string | undefined, limit: number) {
  const text = stripAnsi(value ?? "")
    .replace(/\s+/gu, " ")
    .replace(/[\p{Cc}\p{Cf}]/gu, "")
    .trim()
  if (!text || /\bses_\w+|(?:^|[\s"'`(=])(?:~?\/|\\\\|[A-Za-z]:[\\/])|:\/\//u.test(text)) return
  return truncateWidth(Array.from(text).slice(0, limit + 1).join(""), limit)
}

function folderLabel(directory: string | undefined) {
  return directory ? label(win32.basename(directory), 28) : undefined
}

function sessionLabel(title: string | undefined, sessionID: string) {
  const text = label(title, 48)
  if (!text || isFallbackTitle(text)) return
  if (text === sessionID || text === sessionID.slice(-6) || text === `…${sessionID.slice(-6)}`) return
  return text
}

function hasRunningChild(context: Plugin.Context, sessionID: string) {
  return (
    context.data.session.family(sessionID).some((id) => id !== sessionID && context.data.session.status(id) === "running") ||
    context.data.job.list(sessionID).some((job) => job.kind === "subagent" && job.status === "running")
  )
}

export default Plugin.define({
  id: "opencode.notifications",
  setup(context) {
    const terminal = new Map<string, string>()
    const forms = new Set<string>()
    const permissions = new Set<string>()
    const startupFolders = new Map<string, string>()
    const usage = new Map<string, ExecutionUsage>()
    const reminded = new Set<string>()
    let disposed = false
    let focused = true
    const focus = () => (focused = true)
    const blur = () => (focused = false)
    context.renderer.on("focus", focus)
    context.renderer.on("blur", blur)

    const notify = (
      sessionID: string,
      action: string,
      options: {
        readonly sound: AttentionSoundName
        readonly title?: string
        readonly directory?: string
        readonly completed?: boolean
        readonly error?: string
        readonly current: () => boolean
      },
    ) => {
      if (sessionID === "global") return
      const formTitle = label(options.title, 48)
      const eventFolder = folderLabel(options.directory) || startupFolders.get(sessionID)
      const send = (session: ReturnType<typeof context.data.session.get>, title?: string) => {
        if (disposed || !options.current() || !session || session.parentID !== undefined) return
        if (options.completed && hasRunningChild(context, sessionID)) return
        const project = context.data.project.get(session.projectID)
        const projectLabel =
          label(project?.name, 28) ||
          folderLabel(project?.canonical) ||
          folderLabel(session.location.directory) ||
          eventFolder
        if (!options.completed || title || projectLabel) {
          void context.attention.notify({
            title: formTitle || title || projectLabel,
            message: [action, title, projectLabel].filter(Boolean).join(" · "),
            notification: { when: "blurred" },
            sound: { name: options.sound, when: "always" },
          })
        }
        if (options.error !== undefined) {
          context.ui.toast.show({ sessionID, title: "Session failed", message: options.error, variant: "error" })
        }
      }

      const session = context.data.session.get(sessionID)
      if (session?.parentID !== undefined) return
      const title = sessionLabel(session?.title, sessionID)
      if (title) return send(session, title)

      const tab = context.ui.tabs.list().find((item) => item.sessionID === sessionID)
      const tabTitle = sessionLabel(tab?.title, sessionID)
      if (session && tabTitle) return send(session, tabTitle)
      const route = context.ui.router.current()
      if (!session && !tab && (route.type !== "session" || route.sessionID !== sessionID)) return

      const sendResolved = () => {
        const resolved = context.data.session.get(sessionID)
        send(resolved, sessionLabel(resolved?.title, sessionID) || tabTitle)
      }
      void context.data.session.sync(sessionID).then(sendResolved, sendResolved)
    }

    const resetContext = (sessionID: string, seq: number) => {
      const current = usage.get(sessionID)
      if (current && seq > current.seq) usage.set(sessionID, { seq })
    }

    const ended = (event: ExecutionEnd, message: string) => {
      const { sessionID } = event.data
      if (terminal.has(sessionID)) return
      terminal.set(sessionID, event.id)
      const error = event.type === "session.execution.failed" ? event.data.error : undefined
      if (!error || !["provider.free-limit", "provider.go-limit", "provider.go-access"].includes(error.type)) {
        notify(sessionID, message, {
          sound: error ? "error" : "done",
          directory: event.location?.directory,
          completed: event.type === "session.execution.succeeded",
          error: error?.message,
          current: () => terminal.get(sessionID) === event.id,
        })
      }
      startupFolders.delete(sessionID)
    }

    const dispose = [
      context.data.on("form.created", (event) => {
        if (forms.has(event.data.form.id)) return
        forms.add(event.data.form.id)
        notify(event.data.form.sessionID, "Input needs response", {
          sound: "question",
          title: event.data.form.title,
          directory: event.location?.directory,
          current: () => forms.has(event.data.form.id),
        })
      }),
      context.data.on("form.replied", (event) => forms.delete(event.data.id)),
      context.data.on("form.cancelled", (event) => forms.delete(event.data.id)),
      context.data.on("permission.asked", (event) => {
        if (permissions.has(event.data.id)) return
        permissions.add(event.data.id)
        notify(event.data.sessionID, "Permission needs input", {
          sound: "permission",
          directory: event.location?.directory,
          current: () => permissions.has(event.data.id),
        })
      }),
      context.data.on("permission.replied", (event) => permissions.delete(event.data.requestID)),
      context.data.on("server.connected", () => {
        usage.clear()
        startupFolders.clear()
      }),
      context.data.on("session.execution.started", (event) => {
        const { sessionID } = event.data
        terminal.delete(sessionID)
        const folder = folderLabel(event.location?.directory)
        if (folder) startupFolders.set(sessionID, folder)
        else startupFolders.delete(sessionID)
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
        terminal.delete(event.data.sessionID)
        startupFolders.delete(event.data.sessionID)
        usage.delete(event.data.sessionID)
        reminded.delete(event.data.sessionID)
      }),
      context.data.on("session.moved", (event) => startupFolders.delete(event.data.sessionID)),
      context.data.on("session.execution.succeeded", (event) => {
        const { sessionID } = event.data
        const current = usage.get(sessionID)
        if (current && event.durable.seq > current.seq) usage.delete(sessionID)
        const session = context.data.session.get(sessionID)
        if (session && session.parentID === undefined && hasRunningChild(context, sessionID)) return
        ended(event, "Session done")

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
        ended(event, "Session interrupted")
      }),
      context.data.on("session.execution.failed", (event) => {
        usage.delete(event.data.sessionID)
        ended(event, "Session failed")
      }),
    ]

    return () => {
      disposed = true
      context.renderer.off("focus", focus)
      context.renderer.off("blur", blur)
      dispose.reverse().forEach((cleanup) => cleanup())
    }
  },
})
