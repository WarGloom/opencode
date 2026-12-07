export * as ServiceDrain from "./service-drain.js"

import type { ServerDrain } from "./promise/generated/types.js"
import type { Info } from "./service.js"
import { headers } from "./service-probe.js"

// The server answers a drain request within 5 seconds; allow for a slow connection on top.
const REQUEST_TIMEOUT = 15_000

export type Options = {
  /**
   * The stop hands its running work to the next server: shell commands keep running in the process daemon and Code
   * Mode scripts resume there, and the next server continues each interrupted turn. Only a model response in flight
   * cannot be handed over, so the drain ends once no step receives one, even while steps still run tool calls.
   */
  readonly handoff?: boolean
  /** Called with every answer, so a caller can show what the drain waits for. */
  readonly report?: (status: ServerDrain) => void
}

/**
 * Asks the registered service to finish its model steps in flight and to start no new one, polling until it reports
 * that none is in flight. Throws without stopping anything when the steps do not finish within `seconds` (the server
 * then keeps serving) or when the server predates drains. On success the server holds new steps until it stops.
 */
export async function run(info: Info, seconds: number, options: Options = {}) {
  const { OpenCode, ClientError } = await import("./promise/index.js")
  const client = OpenCode.make({
    baseUrl: info.url,
    headers: headers({
      url: info.url,
      auth: info.password === undefined ? undefined : { type: "basic", username: "opencode", password: info.password },
    }),
  })
  let id: string | undefined
  for (;;) {
    const status = await client.server
      .drain({ timeout: seconds, id }, { signal: AbortSignal.timeout(REQUEST_TIMEOUT) })
      .catch((cause: unknown) => {
        if (cause instanceof ClientError && (cause.cause as { status?: number } | undefined)?.status === 404)
          throw new Error(`The background server (pid ${info.pid}) does not support draining; it was not stopped.`)
        throw cause
      })
    options.report?.(status)
    if (status.state === "drained") return
    // Still engaged, so the steps that finish their tools stay held at their next step until the stop.
    if (options.handoff && status.state === "draining" && status.inFlight.every((step) => step.phase === "tools"))
      return
    if (status.state === "expired")
      throw new Error(
        [
          `Model steps were still in flight after ${seconds}s, so the background server (pid ${info.pid}) was not stopped and keeps serving:`,
          ...steps(status),
        ].join("\n"),
      )
    id = status.id
  }
}

/** A drain answer as text: its state, then one line per step in flight. */
export function describe(status: ServerDrain) {
  return [`drain ${status.state}: ${status.inFlight.length} model step(s) in flight`, ...steps(status)].join("\n")
}

/** One line per step in flight, naming its Session and what it does. */
function steps(status: ServerDrain) {
  return status.inFlight.map(
    (step) => `  ${step.sessionID} ${step.phase === "streaming" ? "receiving a model response" : "running tool calls"}`,
  )
}
