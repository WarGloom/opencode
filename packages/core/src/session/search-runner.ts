export * as SessionSearchRunner from "./search-runner.js"

import { Effect, Schema, Semaphore } from "effect"
import type { Worker } from "node:worker_threads"
import type { Queries, QueryInput } from "./search.js"
import type { Reply, Request, Result } from "./search-worker.js"

/** An idle worker is kept this long, so typing a query does not start one per pause. */
const WORKER_IDLE_MILLIS = 60_000
/** Workers alive at once, including stopped ones whose SQLite statement has not returned yet. */
const MAX_WORKERS = 3

/** Without a cause, the database has no file a worker could open. */
export class WorkerUnavailableError extends Schema.TaggedError<WorkerUnavailableError>()(
  "SessionSearch.WorkerUnavailableError",
  { cause: Schema.optional(Schema.Defect()) },
) {}

/**
 * Runs index queries on workers, each with its own read-only connection to `file`. SQLite is synchronous, so the same
 * query on the server's thread would hold up every request until it returned.
 */
export const make = Effect.fnUntraced(function* (
  file: string | undefined,
  options: { readonly url?: URL; readonly idleMillis?: number } = {},
) {
  const permits = Semaphore.makeUnsafe(MAX_WORKERS)
  const idle = new Map<Worker, ReturnType<typeof setTimeout>>()

  const forget = (worker: Worker) => {
    clearTimeout(idle.get(worker))
    idle.delete(worker)
  }
  const discard = (worker: Worker) => {
    forget(worker)
    return worker.terminate()
  }
  const keep = (worker: Worker) => {
    const timer = setTimeout(() => void discard(worker), options.idleMillis ?? WORKER_IDLE_MILLIS)
    timer.unref()
    idle.set(worker, timer)
  }

  // Resolves once the worker has opened the database. Anything else (no worker_threads, a bundle without the worker
  // entry, a database it cannot open) means the worker is unavailable.
  const spawn = Effect.tryPromise({
    try: async (signal) => {
      const { Worker } = await import("node:worker_threads")
      const worker = new Worker(options.url ?? new URL("./search-worker.js", import.meta.url), {
        workerData: { filename: file },
      })
      const abort = () => void worker.terminate()
      if (signal.aborted) abort()
      signal.addEventListener("abort", abort, { once: true })
      try {
        await new Promise<void>((resolve, reject) => {
          worker.once("message", () => resolve())
          worker.once("error", reject)
          worker.once("exit", (code) => reject(new Error(`session search worker exited with code ${code}`)))
        })
      } catch (cause) {
        void worker.terminate()
        throw cause
      }
      // A worker that dies while idle is replaced by the next search.
      return worker.on("error", () => forget(worker)).once("exit", () => forget(worker))
    },
    catch: (cause) => new WorkerUnavailableError({ cause }),
  })

  yield* Effect.addFinalizer(() => Effect.promise(() => Promise.all(Array.from(idle.keys(), discard))))

  /** Interrupting this stops the worker. */
  const run = <Name extends keyof Queries>(
    name: Name,
    input: QueryInput<Name>,
  ): Effect.Effect<Result<Name>, WorkerUnavailableError> => {
    if (file === undefined) return Effect.fail(new WorkerUnavailableError({}))
    return Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        yield* restore(permits.take(1))
        const free = idle.keys().next().value
        if (free) forget(free)
        const worker = free ?? (yield* restore(spawn).pipe(Effect.onError(() => permits.release(1))))
        const result = yield* restore(request(worker, name, input)).pipe(
          // SQLite cannot be interrupted: a stopped worker lives until its statement returns. The caller does not wait
          // for that, but the worker counts against the limit until then.
          Effect.onError(() =>
            Effect.sync(() => {
              void discard(worker).finally(() => Effect.runFork(permits.release(1)))
            }),
          ),
        )
        keep(worker)
        yield* permits.release(1)
        return result
      }),
    )
  }

  return { run }
})

const request = <Name extends keyof Queries>(worker: Worker, name: Name, input: QueryInput<Name>) =>
  Effect.callback<Result<Name>>((resume) => {
    const settle = (effect: Effect.Effect<Result<Name>>) => {
      cleanup()
      resume(effect)
    }
    const message = (reply: Reply<Name>) => {
      if (reply._tag !== "Ready") settle(Effect.succeed(reply))
    }
    const error = (error: Error) => settle(Effect.die(new Error(error.message)))
    const exit = (code: number) => settle(Effect.die(new Error(`session search worker exited with code ${code}`)))
    const cleanup = () => {
      worker.off("message", message).off("messageerror", error).off("error", error).off("exit", exit)
      // Unref'd so an idle worker never holds the process open.
      worker.unref()
    }
    worker.on("message", message).on("messageerror", error).on("error", error).on("exit", exit)
    worker.ref()
    worker.postMessage({ name, input } satisfies Request<Name>)
    return Effect.sync(cleanup)
  })
