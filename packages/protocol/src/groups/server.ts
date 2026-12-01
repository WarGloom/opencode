import { Schema } from "effect"
import { HttpApiEndpoint, HttpApiGroup, OpenApi } from "effect/http-api"
import { Session } from "@opencode/schema/session"
import { optional, PositiveInt } from "@opencode/schema/schema"
import { ForbiddenError, UnauthorizedError } from "../errors.js"

export const ServerInfo = Schema.Struct({
  version: Schema.String,
  // 0 means the runtime has no OS process identity (e.g. workerd).
  pid: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  // The machine's name, absent where the runtime has none (e.g. workerd).
  hostname: Schema.optional(Schema.String),
  urls: Schema.Array(Schema.String),
  paths: Schema.Struct({
    tmp: Schema.String,
  }),
  // Optional at every level so clients still decode servers that predate a capability.
  capabilities: Schema.optional(
    Schema.Struct({
      persistentPty: Schema.optional(Schema.Boolean),
    }),
  ),
}).annotate({ identifier: "ServerInfo" })
export type ServerInfo = typeof ServerInfo.Type

export const PairingCode = Schema.Struct({
  code: Schema.String,
  expires_in: Schema.Int,
}).annotate({ identifier: "PairingCode" })
export type PairingCode = typeof PairingCode.Type

export const PairingSession = Schema.Struct({
  token: Schema.String,
}).annotate({ identifier: "PairingSession" })
export type PairingSession = typeof PairingSession.Type

export const ServerDrainInput = Schema.Struct({
  // Seconds the steps in flight get to finish before the drain expires and the server keeps serving.
  timeout: PositiveInt,
  // The `id` of an earlier answer, to read that drain's outcome after it ended.
  id: optional(Schema.String),
}).annotate({ identifier: "ServerDrainInput" })
export type ServerDrainInput = typeof ServerDrainInput.Type

export const ServerDrain = Schema.Struct({
  id: Schema.String,
  state: Schema.Literals(["draining", "drained", "expired"]),
  inFlight: Schema.Array(
    Schema.Struct({
      sessionID: Session.ID,
      phase: Schema.Literals(["streaming", "tools"]),
    }),
  ),
}).annotate({ identifier: "ServerDrain" })
export type ServerDrain = typeof ServerDrain.Type

export const PAIRING_CONNECT_PATH = "/auth/connect/:code"

const PAIRING_CONNECT_URL = /^\/auth\/connect\/[^/]+$/

export function isPairingConnectURL(url: URL) {
  return PAIRING_CONNECT_URL.test(url.pathname)
}

export const ServerGroup = HttpApiGroup.make("server.server")
  .add(
    HttpApiEndpoint.get("server.info", "/api/info", {
      success: ServerInfo,
    }).annotateMerge(
      OpenApi.annotations({
        identifier: "server.info",
        summary: "Get server info",
        description: "Return the server identity, connection URLs, paths, and readiness status.",
      }),
    ),
  )
  .add(
    HttpApiEndpoint.post("server.drain", "/api/drain", {
      payload: ServerDrainInput,
      success: ServerDrain,
    }).annotateMerge(
      OpenApi.annotations({
        identifier: "server.drain",
        summary: "Drain model steps",
        description:
          "Stop starting model steps and wait for the steps in flight, so the server can be stopped without cutting a model response. Answers within a few seconds; repeat the request with the returned id until the state is drained or expired. Once drained, new steps stay held until the server stops, or until no request arrives for 30 seconds. An expired drain releases them and the server keeps serving.",
      }),
    ),
  )
  .add(
    HttpApiEndpoint.post("server.pair", "/api/pair", {
      success: PairingCode,
      error: ForbiddenError,
    }).annotateMerge(
      OpenApi.annotations({
        identifier: "server.pair",
        summary: "Create pairing code",
        description: "Create a short-lived, single-use code for a /auth/connect/:code pairing link.",
      }),
    ),
  )
  .add(
    HttpApiEndpoint.get("server.connect", PAIRING_CONNECT_PATH, {
      params: { code: Schema.String },
      success: PairingSession,
      error: [UnauthorizedError, ForbiddenError],
    }).annotateMerge(
      OpenApi.annotations({
        identifier: "server.connect",
        summary: "Redeem pairing code",
        description:
          "Redeem a pairing code. Browsers receive a session cookie and a redirect to the web app; requests that accept JSON receive a session token to use as the password.",
      }),
    ),
  )
  .annotateMerge(OpenApi.annotations({ title: "server" }))
