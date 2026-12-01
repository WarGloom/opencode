export * as SessionMessagePage from "./message-page.js"

import { Effect, Option, Schema } from "effect"
import type { Session } from "@opencode/schema/session"
import { SessionMessage } from "./message.js"
import type { SessionStore } from "./store.js"

const DefaultLimit = 50

const Cursor = Schema.Struct({
  id: SessionMessage.ID,
  order: Schema.Union([Schema.Literal("asc"), Schema.Literal("desc")]),
  direction: Schema.Union([Schema.Literal("previous"), Schema.Literal("next")]),
})

const decodeCursor = Schema.decodeUnknownOption(Schema.fromJsonString(Cursor))

const cursor = {
  encode(message: { readonly id: SessionMessage.ID }, order: "asc" | "desc", direction: "previous" | "next") {
    return Buffer.from(JSON.stringify({ id: message.id, order, direction })).toString("base64url")
  },
  decode(input: string) {
    return decodeCursor(Buffer.from(input, "base64url").toString("utf8"))
  },
}

export class InvalidCursorError extends Schema.TaggedError<InvalidCursorError>()("Session.InvalidMessageCursorError", {
  message: Schema.String,
}) {}

export interface Query {
  readonly sessionID: Session.ID
  readonly limit?: number | undefined
  readonly order?: "asc" | "desc" | undefined
  readonly cursor?: string | undefined
  readonly type?: SessionMessage.Type | undefined
}

/** One page of a Session's messages behind the opaque cursor that the HTTP API and the plugin host share. */
export function list<Message extends { readonly id: SessionMessage.ID }, E>(
  query: Query,
  read: (input: SessionStore.MessagesInput) => Effect.Effect<ReadonlyArray<Message>, E>,
) {
  return Effect.gen(function* () {
    if (query.cursor && query.order !== undefined)
      return yield* new InvalidCursorError({ message: "Cursor cannot be combined with order" })
    const decoded = query.cursor
      ? (Option.getOrUndefined(cursor.decode(query.cursor)) ??
        (yield* new InvalidCursorError({ message: "Invalid cursor" })))
      : undefined
    const order = decoded?.order ?? query.order ?? "desc"
    const messages = yield* read({
      sessionID: query.sessionID,
      limit: query.limit ?? DefaultLimit,
      order,
      type: query.type,
      cursor: decoded ? { id: decoded.id, direction: decoded.direction } : undefined,
    })
    const first = messages[0]
    const last = messages.at(-1)
    return {
      data: messages,
      cursor: {
        previous: first ? cursor.encode(first, order, "previous") : undefined,
        next: last ? cursor.encode(last, order, "next") : undefined,
      },
    }
  })
}
