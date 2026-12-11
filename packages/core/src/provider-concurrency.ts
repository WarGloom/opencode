export * as ProviderConcurrency from "./provider-concurrency.js"

import { Context, Deferred, Effect, Exit, Layer, Stream } from "effect"
import { makeGlobalNode } from "@opencode/util/effect/app-node"

export interface Interface {
  /**
   * Runs `effect` once the provider has a free slot, and holds the slot until `effect` ends or is interrupted. A
   * `limit` of `undefined` leaves the call ungated. Each waiter is judged by the limit it asked with, so a changed
   * config applies to the next waiter without a restart.
   */
  readonly run: <A, E, R>(
    providerID: string,
    limit: number | undefined,
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E, R>
  /** Like `run`, with the slot held from before the first element until the stream ends or is interrupted. */
  readonly stream: <A, E, R>(
    providerID: string,
    limit: number | undefined,
    stream: Stream.Stream<A, E, R>,
  ) => Stream.Stream<A, E, R>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/ProviderConcurrency") {}

interface Waiter {
  readonly limit: number
  readonly granted: Deferred.Deferred<void>
}

interface Slots {
  active: number
  readonly waiters: Waiter[]
}

export const layer = Layer.effect(
  Service,
  Effect.sync(() => {
    // One entry per provider with active or queued calls, shared by every Location of this process.
    const providers = new Map<string, Slots>()

    // Grants freed slots in arrival order; the head waiter blocks later ones, even those with a higher limit.
    const dispatch = (providerID: string, slots: Slots) => {
      while (slots.waiters.length > 0 && slots.active < slots.waiters[0].limit) {
        slots.active++
        Deferred.doneUnsafe(slots.waiters.shift()!.granted, Exit.void)
      }
      if (slots.active === 0 && slots.waiters.length === 0) providers.delete(providerID)
    }

    const release = (providerID: string, slots: Slots) =>
      Effect.sync(() => {
        slots.active--
        dispatch(providerID, slots)
      })

    // Interruptible: a cancelled waiter leaves the queue, or returns the slot it was granted at the same moment.
    const wait = (providerID: string, limit: number) =>
      Effect.suspend(() => {
        const slots = providers.get(providerID) ?? { active: 0, waiters: [] }
        providers.set(providerID, slots)
        const waiter = { limit, granted: Deferred.makeUnsafe<void>() }
        slots.waiters.push(waiter)
        dispatch(providerID, slots)
        return Deferred.await(waiter.granted).pipe(
          Effect.onInterrupt(() =>
            Effect.suspend(() => {
              const index = slots.waiters.indexOf(waiter)
              if (index < 0) return release(providerID, slots)
              slots.waiters.splice(index, 1)
              return Effect.sync(() => dispatch(providerID, slots))
            }),
          ),
          Effect.as(slots),
        )
      })

    return Service.of({
      run: (providerID, limit, effect) =>
        limit === undefined
          ? effect
          : Effect.uninterruptibleMask((restore) =>
              Effect.gen(function* () {
                const slots = yield* restore(wait(providerID, limit))
                return yield* restore(effect).pipe(Effect.ensuring(release(providerID, slots)))
              }),
            ),
      stream: (providerID, limit, stream) =>
        limit === undefined
          ? stream
          : Stream.unwrap(
              Effect.uninterruptibleMask((restore) =>
                Effect.gen(function* () {
                  const slots = yield* restore(wait(providerID, limit))
                  yield* Effect.addFinalizer(() => release(providerID, slots))
                  return stream
                }),
              ),
            ),
    })
  }),
)

export const node = makeGlobalNode({ service: Service, layer, deps: [] })
