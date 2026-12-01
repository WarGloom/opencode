import { Session } from "@opencode/core/session"
import { SessionMessagePage } from "@opencode/core/session/message-page"
import { Effect } from "effect"
import { HttpServerResponse } from "effect/http"
import { HttpApiBuilder } from "effect/http-api"
import { Api } from "../api"
import { wantsMediaRefs } from "../media-uri"
import { InvalidCursorError } from "@opencode/protocol/errors"
import { SessionMediaMessagesResponse } from "@opencode/protocol/groups/message"
import { failedMessageDecode, missingSession } from "./session-error"

const invalidCursor = (error: SessionMessagePage.InvalidCursorError) =>
  new InvalidCursorError({ message: error.message })

export const MessageHandler = HttpApiBuilder.group(Api, "server.message", (handlers) =>
  Effect.gen(function* () {
    const session = yield* Session.Service

    return handlers.handle(
      "session.messages",
      Effect.fnUntraced(function* (ctx) {
        const query = { ...ctx.query, sessionID: ctx.params.sessionID }
        if (wantsMediaRefs(ctx.request)) {
          const page = yield* SessionMessagePage.list(query, session.messagesWithRefs).pipe(
            Effect.catchTag("Session.InvalidMessageCursorError", invalidCursor),
            Effect.catchTag("Session.NotFoundError", missingSession),
            Effect.catchTag("Session.MessageDecodeError", failedMessageDecode),
          )
          return yield* HttpServerResponse.schemaJson(SessionMediaMessagesResponse)(page).pipe(Effect.orDie)
        }
        return yield* SessionMessagePage.list(query, session.messages).pipe(
          Effect.catchTag("Session.InvalidMessageCursorError", invalidCursor),
          Effect.catchTag("Session.NotFoundError", missingSession),
          Effect.catchTag("Session.MessageDecodeError", failedMessageDecode),
        )
      }),
    )
  }),
)
