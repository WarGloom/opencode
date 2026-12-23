import { expect, test } from "bun:test"
import { Effect, Logger } from "effect"
import { watchEventLoop } from "../src/event-loop-stall"

test("warns about a main-thread stall with CPU and major page-fault deltas", async () => {
  const warning = Promise.withResolvers<unknown>()
  const logging = Logger.layer([Logger.make(({ logLevel, message }) => {
    if (logLevel === "Warn") warning.resolve(message)
  })], { mergeWithExisting: true })
  await Effect.runPromise(Effect.scoped(Effect.gen(function* () {
    yield* watchEventLoop
    // Block the actual main thread past the one-second tick plus the two-second lag threshold.
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 3_100)
    expect(yield* Effect.promise(() => warning.promise).pipe(Effect.timeout("5 seconds"))).toEqual([
      "server event loop stalled",
      {
        stallMs: expect.any(Number),
        sampleMs: expect.any(Number),
        cpuMs: expect.any(Number),
        majorPageFaults: expect.any(Number),
      },
    ])
  })).pipe(Effect.provide(logging)))
}, 15_000)
