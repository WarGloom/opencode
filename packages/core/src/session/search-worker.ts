import { parentPort, workerData } from "node:worker_threads"
import { sqliteLayer } from "#sqlite"
import { Cause, Effect, Option } from "effect"
import { EffectDrizzleSqlite } from "../database/drizzle.js"
import { runQuery, type Queries, type QueryInput, type QueryOutput } from "./search.js"

export type Request<Name extends keyof Queries> = { readonly name: Name; readonly input: QueryInput<Name> }
export type Result<Name extends keyof Queries> =
  | { readonly _tag: "Done"; readonly output: QueryOutput<Name> }
  | { readonly _tag: "IndexUnavailable"; readonly reason: string }
  | { readonly _tag: "Died"; readonly message: string }
export type Reply<Name extends keyof Queries> = { readonly _tag: "Ready" } | Result<Name>

const port = parentPort
if (port) {
  // Failing to open the database throws out of the worker before Ready, so the server searches in-process instead.
  void Effect.gen(function* () {
    const db = yield* EffectDrizzleSqlite.makeWithDefaults()
    // The runner sends one request at a time.
    port.on("message", (request: Request<keyof Queries>) => {
      void runQuery(db, request.name, request.input)
        .pipe(
          Effect.map((output): Result<keyof Queries> => ({ _tag: "Done", output })),
          Effect.catchCause((cause) => {
            const error = Option.getOrUndefined(Cause.findErrorOption(cause))
            return Effect.succeed<Result<keyof Queries>>(
              error
                ? { _tag: "IndexUnavailable", reason: error.reason }
                : { _tag: "Died", message: Cause.pretty(cause) },
            )
          }),
          Effect.runPromise,
        )
        .then((result) => port.postMessage(result satisfies Reply<keyof Queries>))
    })
    port.postMessage({ _tag: "Ready" } satisfies Reply<keyof Queries>)
    return yield* Effect.never
  }).pipe(Effect.provide(sqliteLayer({ filename: workerData.filename, readonly: true })), Effect.runPromise)
}
