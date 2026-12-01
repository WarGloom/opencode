export * as ServiceDrain from "./service-drain.js"

import type { Info } from "./service.js"
import { headers } from "./service-probe.js"

// The server answers a drain request within 5 seconds; allow for a slow connection on top.
const REQUEST_TIMEOUT = 15_000

/**
 * Asks the registered service to finish its model steps in flight and to start no new one, polling until it reports
 * that none is in flight. Throws without stopping anything when the steps do not finish within `seconds` (the server
 * then keeps serving) or when the server predates drains. On success the server holds new steps until it stops.
 */
export async function run(info: Info, seconds: number) {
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
    if (status.state === "drained") return
    if (status.state === "expired")
      throw new Error(
        [
          `Model steps were still in flight after ${seconds}s, so the background server (pid ${info.pid}) was not stopped and keeps serving:`,
          ...status.inFlight.map((step) => `  ${step.sessionID} ${step.phase === "streaming" ? "receiving a model response" : "running tool calls"}`),
        ].join("\n"),
      )
    id = status.id
  }
}
