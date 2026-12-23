import { createMemo, createResource, createSignal, onCleanup, onMount, Show, type JSX } from "solid-js"
import path from "path"
import type { ExperimentalSessionSearchOutput, SessionInfo } from "@opencode/client"
import { Project } from "@opencode/schema/project"
import { TextAttributes, type RGBA } from "@opentui/core"
import { DIALOG_LIST_INSET, dialogWidth, useDialog } from "../ui/dialog"
import { DialogSelect, dialogSelectContentWidth } from "../ui/dialog-select"
import { useRoute } from "../context/route"
import { useData } from "../context/data"
import { Keymap } from "../context/keymap"
import { Locale } from "../util/locale"
import { useTheme } from "../context/theme"
import { useClient } from "../context/client"
import { useLocal } from "../context/local"
import { createDebouncedSignal } from "../util/signal"
import { useToast } from "../ui/toast"
import { DialogSessionRename } from "./dialog-session-rename"
import { Spinner } from "./spinner"
import { errorMessage } from "../util/error"
import { useSessionTabs } from "../context/session-tabs"
import { useStorage } from "../context/storage"
import { useConfig, useNewDesigns } from "../config"
import { parseSessionID } from "@opencode/util/session-mention"
import { withTimestampedFallback } from "@opencode/util/session-title-fallback"
import { projectName } from "../util/project"
import { useLocation } from "../context/location"
import { useTerminalDimensions } from "../util/terminal-dimensions"

type SearchMode = "titles" | "messages"

export function DialogSessionList() {
  const dialog = useDialog()
  const route = useRoute()
  const data = useData()
  const theme = useTheme().surface("dialog")
  const client = useClient()
  const local = useLocal()
  const sessionTabs = useSessionTabs()
  const config = useConfig().data
  const newDesigns = useNewDesigns()
  const toast = useToast()
  const activeLocation = useLocation()
  const [filter, setFilter] = createSignal("")
  const shortcuts = Keymap.useShortcuts()
  const [search, setSearch] = createDebouncedSignal("", 150)
  const [toDelete, setToDelete] = createSignal<string>()
  const [prefs, updatePrefs] = useStorage().store("session-list", {
    initial: { allProjects: config.tabs?.scope !== "cwd" },
  })
  const allProjects = () => prefs.allProjects
  const [mode, setMode] = createSignal<SearchMode>("titles")
  const dimensions = useTerminalDimensions()
  // Aborting a message search also stops it on the server, so each dialog runs one at a time.
  let messageSearch: AbortController | undefined
  onCleanup(() => messageSearch?.abort())
  const pickerLocation = () =>
    (route.data.type === "session" ? data.session.get(route.data.sessionID)?.location : undefined) ??
    activeLocation.ref ??
    data.location.default()

  const [searchResults, { mutate: setSearchResults }] = createResource(
    () => ({
      query: search().trim(),
      mode: mode(),
      allProjects: allProjects(),
      location: pickerLocation(),
    }),
    async ({ query, mode, allProjects, location }) => {
      messageSearch?.abort()
      const controller = new AbortController()
      messageSearch = controller
      try {
        if (!data.location.info(location)) await data.location.sync(location)
        const current = data.location.info(location)
        if (!current) throw new Error("Location unavailable")
        const scope = {
          ...(allProjects
            ? {}
            : current.project.id === Project.ID.global
              ? { directory: current.directory }
              : {
                  project: current.project.id,
                  subpath: path.relative(current.project.directory, current.directory).replaceAll("\\", "/"),
                }),
          limit: 50,
          parentID: null,
          archived: false,
        }
        const found =
          mode === "messages"
            ? await client.api.experimental.session.search(
                { ...scope, ...(query ? { query } : {}) },
                { signal: controller.signal },
              )
            : undefined
        if (found && (query || found.status === "off" || found.status === "failed"))
          return { query, mode, allProjects, sessions: found.data.map((item) => item.session), found, error: undefined }
        const exactID = parseSessionID(query)
        const [listed, exact] = await Promise.all([
          client.api.session.list({ ...scope, ...(query ? { search: query } : {}), order: "desc" }),
          exactID
            ? client.api.session
                .get({ sessionID: exactID })
                .then((session) => (session.id === exactID ? session : undefined))
                .catch(() => undefined)
            : Promise.resolve(undefined),
        ])
        const sessions = exact ? [exact, ...listed.data.filter((session) => session.id !== exact.id)] : listed.data
        return { query, mode, allProjects, sessions, found, error: undefined }
      } catch (error) {
        // A transient transport failure must degrade search, not crash the TUI
        // through the root ErrorBoundary when the errored resource is read.
        return { query, mode, allProjects, sessions: [] as SessionInfo[], found: undefined, error }
      }
    },
  )

  const currentSessionID = createMemo(() => (route.data.type === "session" ? route.data.sessionID : undefined))
  const localSessions = createMemo(() => {
    const raw = filter().trim()
    const query = raw.toLowerCase()
    const exactID = parseSessionID(raw)
    if (exactID) {
      const exact = data.session.get(exactID)
      if (exact) return [exact]
    }
    const current = data.location.info(pickerLocation())
    const sessions = data.session
      .list()
      .filter(
        (session) =>
          session.time.archived === undefined &&
          (allProjects() ||
            (session.projectID === current?.project.id && session.location.directory === current.directory)),
      )
    if (!query) return sessions
    return sessions.filter((session) => !session.parentID && !data.session.sideParent(session.id) && matches(session, query))
  })
  const messageResult = createMemo(() => {
    const result = searchResults.latest
    return mode() === "messages" && result?.mode === "messages" ? result : undefined
  })
  const snippets = createMemo(
    () => new Map(messageResult()?.found?.data.map((item) => [item.session.id, item.snippet] as const)),
  )
  const sessions = createMemo(() => {
    const query = filter().trim()
    // Only the server can match message text, so until it answers the previous results stay.
    if (mode() === "messages") return messageResult()?.sessions ?? []
    const local = localSessions()
    if (query !== search().trim()) return searchResults.latest?.sessions ?? local
    if (searchResults.loading) return searchResults.latest?.sessions ?? []
    const result = searchResults()
    if (result?.query !== query || result.mode !== mode() || result.allProjects !== allProjects() || result.error)
      return local
    return result.sessions
  })
  const searchState = createMemo(() => {
    const query = filter().trim()
    const messages = mode() === "messages"
    if (query !== search().trim() || searchResults.loading)
      return {
        message: query ? (messages ? "Searching messages…" : "Searching sessions…") : "Loading sessions…",
        error: false,
      }
    const result = searchResults()
    if (messages && result?.found) {
      const notice = searchNotice(result.found)
      if (notice) return notice
      if (query) return { message: "No messages found", error: false }
    }
    if (result?.query === query && result.error)
      return {
        message: query ? "Could not search sessions. Change the search to try again." : "Could not load sessions.",
        error: true,
      }
    return { message: query ? "No sessions found" : "No sessions available", error: false }
  })

  const quickSwitchHint = createMemo(() => {
    if (sessionTabs.enabled()) return
    const first = shortcuts.get("session.quick_switch.1")
    const last = shortcuts.get("session.quick_switch.9")
    if (!first || !last) return
    return quickSwitchRange(first, last)
  })
  const quickSwitchFooterHints = createMemo(() => {
    const hint = quickSwitchHint()
    return hint && local.session.slots().length > 0 ? [{ title: "switch", label: hint }] : []
  })
  const currentProjectName = createMemo(() => {
    const current = data.location.info(pickerLocation())
    if (!current) return ""
    const project = data.project.get(current.project.id)
    return projectName(project) ?? ""
  })

  const sessionMap = createMemo(() => {
    const query = filter().trim()
    const exactID = parseSessionID(query)
    const result = new Map(
      sessions()
        .filter((session) => (!session.parentID && !data.session.sideParent(session.id)) || session.id === exactID)
        .map((session) => [session.id, session]),
    )
    if (sessionTabs.enabled() || mode() === "messages") return result

    // Pins are global, even when the current directory or page excludes them.
    const search = query.toLowerCase()
    for (const id of local.session.pinned()) {
      if (result.has(id)) continue
      const session = data.session.get(id)
      if (!session || session.parentID || data.session.sideParent(id) || session.time.archived !== undefined) continue
      if (search && !matches(session, search)) continue
      result.set(id, session)
    }
    return result
  })

  const options = createMemo(() => {
    const today = new Date().toDateString()
    const pinned = sessionTabs.enabled() ? [] : local.session.pinned().flatMap((id) => sessionMap().get(id) ?? [])
    const pinnedSet = new Set(pinned.map((session) => session.id))
    const slotByID = new Map(local.session.slots().map((sessionID, index) => [sessionID, index + 1]))

    const option = (session: SessionInfo, category: string) => {
      const directory = session.location.directory
      const project = data.project.get(session.projectID)
      const root = session.subpath ? path.resolve(directory, ...session.subpath.split("/").map(() => "..")) : directory
      const relative = path.relative(project?.canonical ?? root, root)
      const footer =
        relative.startsWith("..") || path.isAbsolute(relative)
          ? Locale.truncate(path.basename(relative), 25)
          : undefined
      const slot = sessionTabs.enabled() ? undefined : slotByID.get(session.id)
      const deleting = toDelete() === session.id
      const snippet = snippets().get(session.id)
      const attention = sessionTabs.status(session.id).attention
      return {
        title: deleting
          ? `Press ${shortcuts.get("session.delete")} again to confirm`
          : withTimestampedFallback(session),
        value: session.id,
        category,
        footer,
        // Cut at the end, because the match is near the start.
        details: snippet
          ? [
              Locale.truncateWidth(
                snippet,
                dialogSelectContentWidth(Math.min(dialogWidth("large"), dimensions().width)),
              ),
            ]
          : undefined,
        bg: deleting ? theme.background.action.destructive.focused : undefined,
        fg: deleting ? theme.text.action.destructive.focused : undefined,
        gutter: sessionStatusGutter(
          theme,
          attention,
          !attention &&
            (data.session.status(session.id) === "running" ||
              data.session.family(session.id).some((id) => data.session.status(id) === "running")),
          slot === undefined ? undefined : () => <text fg={theme.hue.accent[200]}>{slot}</text>,
        ),
      }
    }

    // Message results fill the list under one line that says when they are outdated or incomplete.
    const found = messageResult()?.found
    const searching = mode() === "messages" && (filter().trim() !== search().trim() || searchResults.loading)
    const notice = searching
      ? searchState().message
      : found?.status === "building"
        ? searchNotice(found)?.message
        : undefined
    const remaining = Array.from(sessionMap().values())
      .filter((session) => !pinnedSet.has(session.id))
      .map((session) => {
        const date = new Date(session.time.updated).toDateString()
        return option(session, notice ?? (date === today ? "Today" : date))
      })

    return [...pinned.map((session) => option(session, "Pinned")), ...remaining]
  })

  onMount(() => dialog.setSize("large"))

  return (
    <DialogSelect
      title="Sessions"
      titleView={
        <box flexDirection="row">
          <text fg={theme.text.base} attributes={TextAttributes.BOLD}>
            Sessions
          </text>
          <Show when={!allProjects() && currentProjectName()}>
            <text fg={theme.text.muted}> for {currentProjectName()}</text>
          </Show>
        </box>
      }
      searchInTitle
      placeholder={mode() === "messages" ? "Search messages" : undefined}
      titlePlaceholder={
        (mode() === "messages" ? "Search messages" : "Search sessions") +
        (!allProjects() && currentProjectName() ? ` in ${currentProjectName()}` : "")
      }
      options={options()}
      skipFilter={true}
      current={currentSessionID()}
      focusCurrent={false}
      preserveSelection
      onFilter={(query) => {
        setFilter(query)
        setSearch(query)
      }}
      bindings={[
        {
          bind: "tab",
          title: mode() === "messages" ? "Search session titles" : "Search message text",
          group: "Dialog",
          run: () => {
            setToDelete(undefined)
            setMode((mode) => (mode === "messages" ? "titles" : "messages"))
          },
        },
        {
          bind: "ctrl+a",
          title: allProjects() ? "Show current directory sessions" : "Show all project sessions",
          group: "Dialog",
          run: () => {
            void updatePrefs((draft) => {
              draft.allProjects = !draft.allProjects
            }).catch(() => {})
          },
        },
      ]}
      emptyView={
        <box paddingLeft={DIALOG_LIST_INSET} paddingRight={DIALOG_LIST_INSET}>
          <text fg={searchState().error ? theme.text.feedback.error.base : theme.text.muted}>
            {searchState().message}
          </text>
        </box>
      }
      noMatchView={
        <box paddingLeft={DIALOG_LIST_INSET} paddingRight={DIALOG_LIST_INSET}>
          <text fg={searchState().error ? theme.text.feedback.error.base : theme.text.muted}>
            {searchState().message}
          </text>
        </box>
      }
      onMove={() => setToDelete(undefined)}
      onSelect={(option) => {
        const selected = sessionMap().get(option.value)
        if (selected) activeLocation.set(selected.location)
        route.navigate({ type: "session", sessionID: option.value })
        dialog.clear()
      }}
      actions={[
        {
          command: "session.pin.toggle",
          title: "pin/unpin",
          hidden: sessionTabs.enabled(),
          onTrigger: (option) => local.session.togglePin(option.value),
        },
        {
          command: "session.delete",
          title: "delete",
          onTrigger: (option: { value: string }) => {
            if (toDelete() !== option.value) {
              setToDelete(option.value)
              return
            }
            void client.api.session
              .remove({ sessionID: option.value })
              .then(() => {
                setSearchResults((result) =>
                  result
                    ? { ...result, sessions: result.sessions.filter((session) => session.id !== option.value) }
                    : result,
                )
              })
              .catch((error) => {
                setToDelete(undefined)
                toast.show({
                  message: `Failed to delete session: ${errorMessage(error)}`,
                  variant: "error",
                  duration: 5000,
                })
              })
          },
        },
        {
          command: "session.rename",
          title: "rename",
          onTrigger: (option: { value: string }) => {
            // The row title may be the delete confirmation prompt, so prefill from the session itself.
            const session = sessionMap().get(option.value)
            DialogSessionRename.show(dialog, option.value, session && withTimestampedFallback(session))
          },
        },
      ]}
      footerHints={[
        ...(newDesigns() ? [] : quickSwitchFooterHints()),
        { title: mode() === "messages" ? "titles" : "messages", label: "tab", side: "right" },
        { title: allProjects() ? "current directory" : "all projects", label: "ctrl+a", side: "right" },
      ]}
    />
  )
}

/** What the list says instead of, or above, message search results. */
function searchNotice(found: ExperimentalSessionSearchOutput) {
  if (found.status === "off")
    return {
      message: 'Message search is off. To turn it on, set "experimental": { "sqlite_fts": true } in opencode.json.',
      error: false,
    }
  if (found.status === "building") {
    const progress = found.progress?.total
      ? ` (${Math.min(99, Math.floor((found.progress.processed / found.progress.total) * 100))}%)`
      : ""
    return { message: `Message index is still being built${progress}. Older messages may be missing.`, error: false }
  }
  if (found.status === "failed")
    return { message: "The message index could not be built. Restart OpenCode to try again.", error: true }
  if (found.status === "timeout")
    return { message: "The search was stopped after 10 seconds. Try a longer or less common word.", error: true }
}

function matches(session: SessionInfo, query: string) {
  return withTimestampedFallback(session).toLowerCase().includes(query) || session.id.toLowerCase().includes(query)
}

function quickSwitchRange(first: string, last: string) {
  const prefix = first.slice(0, -1)
  if (first.endsWith("1") && last === `${prefix}9`) return `${prefix}1-9`
  return `${first} through ${last}`
}

export function sessionStatusGutter(
  theme: ReturnType<ReturnType<typeof useTheme>["surface"]>,
  attention: "permission" | "question" | false,
  running: boolean,
  fallback?: () => JSX.Element,
) {
  if (attention) {
    return (color: RGBA) => (
      <text
        fg={color === theme.text.action.primary.focused ? color : theme.text.feedback.warning.base}
        attributes={TextAttributes.BOLD}
      >
        {attention === "permission" ? "!" : "?"}
      </text>
    )
  }
  if (running) return (color: RGBA) => <Spinner color={color} />
  return fallback
}
