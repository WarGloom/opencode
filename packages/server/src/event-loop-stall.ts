import { Effect } from "effect"

const intervalMs = 1_000
const stallThresholdMs = 2_000

export const watchEventLoop = Effect.gen(function* () {
  const runFork = Effect.runForkWith(yield* Effect.context())
  yield* Effect.acquireRelease(
    Effect.sync(() => {
      let previousTime = performance.now()
      let previousUsage = process.resourceUsage()
      return setInterval(() => {
        const now = performance.now()
        const usage = process.resourceUsage()
        const sampleMs = now - previousTime
        const stallMs = sampleMs - intervalMs
        if (stallMs > stallThresholdMs) {
          const cpuMicros =
            usage.userCPUTime - previousUsage.userCPUTime + (usage.systemCPUTime - previousUsage.systemCPUTime)
          runFork(
            Effect.logWarning("server event loop stalled", {
              stallMs: Math.round(stallMs),
              sampleMs: Math.round(sampleMs),
              cpuMs: Math.round(cpuMicros / 1_000),
              majorPageFaults: usage.majorPageFault - previousUsage.majorPageFault,
            }),
          )
        }
        previousTime = now
        previousUsage = usage
      }, intervalMs).unref()
    }),
    (timer) => Effect.sync(() => clearInterval(timer)),
  )
})
