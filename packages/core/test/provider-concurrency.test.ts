import { expect } from "bun:test"
import { Deferred, Effect, Fiber, Stream } from "effect"
import { ProviderConcurrency } from "@opencode/core/provider-concurrency"
import { testEffect } from "./lib/effect"

const it = testEffect(ProviderConcurrency.layer)

// A call that records when it starts, then holds its slot until the test releases it.
const held = (order: string[], name: string, release: Deferred.Deferred<void>) =>
  Effect.sync(() => order.push(name)).pipe(Effect.andThen(Deferred.await(release)), Effect.as(name))

it.effect("leaves an unconfigured provider unlimited", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const release = yield* Deferred.make<void>()
    const order: string[] = []
    const fibers = yield* Effect.forEach(["a", "b", "c"], (name) =>
      limiter.run("meridian", undefined, held(order, name, release)).pipe(Effect.forkChild({ startImmediately: true })),
    )
    expect(order).toEqual(["a", "b", "c"])
    yield* Deferred.succeed(release, undefined)
    yield* Fiber.awaitAll(fibers)
  }),
)

it.effect("shares one cap across callers and starts waiters in order as slots free", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    const gates = new Map(
      yield* Effect.forEach(["a", "b", "c", "d"], (name) =>
        Deferred.make<void>().pipe(Effect.map((gate) => [name, gate] as const)),
      ),
    )
    // Callers in different Locations reach the same limiter with the same provider, so one loop stands for both.
    const fibers = yield* Effect.forEach(["a", "b", "c", "d"], (name) =>
      limiter
        .run("meridian", 2, held(order, name, gates.get(name)!))
        .pipe(Effect.forkChild({ startImmediately: true })),
    )
    expect(order).toEqual(["a", "b"])
    yield* Deferred.succeed(gates.get("a")!, undefined)
    yield* Fiber.join(fibers[0])
    expect(order).toEqual(["a", "b", "c"])
    yield* Deferred.succeed(gates.get("b")!, undefined)
    yield* Fiber.join(fibers[1])
    expect(order).toEqual(["a", "b", "c", "d"])
    yield* Deferred.succeed(gates.get("c")!, undefined)
    yield* Deferred.succeed(gates.get("d")!, undefined)
    yield* Fiber.awaitAll(fibers)
  }),
)

it.effect("limits each provider on its own", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    const release = yield* Deferred.make<void>()
    const fibers = yield* Effect.forEach(
      [
        ["meridian", "a"],
        ["openai", "b"],
        ["meridian", "c"],
      ] as const,
      ([provider, name]) =>
        limiter.run(provider, 1, held(order, name, release)).pipe(Effect.forkChild({ startImmediately: true })),
    )
    expect(order).toEqual(["a", "b"])
    yield* Deferred.succeed(release, undefined)
    yield* Fiber.awaitAll(fibers)
    expect(order).toEqual(["a", "b", "c"])
  }),
)

it.effect("hands the slot to the next waiter when a call fails", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    const gate = yield* Deferred.make<void>()
    const failing = yield* limiter
      .run("meridian", 1, Deferred.await(gate).pipe(Effect.andThen(Effect.fail("boom"))))
      .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }))
    const next = yield* limiter
      .run(
        "meridian",
        1,
        Effect.sync(() => order.push("next")),
      )
      .pipe(Effect.forkChild({ startImmediately: true }))
    expect(order).toEqual([])
    yield* Deferred.succeed(gate, undefined)
    expect(yield* Fiber.join(failing)).toBe("boom")
    yield* Fiber.join(next)
    expect(order).toEqual(["next"])
  }),
)

it.effect("drops an interrupted waiter without leaking or losing a slot", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    const gate = yield* Deferred.make<void>()
    const owner = yield* limiter
      .run("meridian", 1, held(order, "owner", gate))
      .pipe(Effect.forkChild({ startImmediately: true }))
    const cancelled = yield* limiter
      .run(
        "meridian",
        1,
        Effect.sync(() => order.push("cancelled")),
      )
      .pipe(Effect.forkChild({ startImmediately: true }))
    const next = yield* limiter
      .run(
        "meridian",
        1,
        Effect.sync(() => order.push("next")),
      )
      .pipe(Effect.forkChild({ startImmediately: true }))
    yield* Fiber.interrupt(cancelled)
    yield* Deferred.succeed(gate, undefined)
    yield* Fiber.joinAll([owner, next])
    expect(order).toEqual(["owner", "next"])
    // Every slot came back: a fresh call starts at once.
    expect(yield* limiter.run("meridian", 1, Effect.succeed("fresh"))).toBe("fresh")
  }),
)

it.effect("releases the slot when a running call is interrupted", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const running = yield* limiter.run("meridian", 1, Effect.never).pipe(Effect.forkChild({ startImmediately: true }))
    yield* Fiber.interrupt(running)
    expect(yield* limiter.run("meridian", 1, Effect.succeed("after"))).toBe("after")
  }),
)

it.effect("holds a stream's slot until the stream ends, and releases it on interruption", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    const gate = yield* Deferred.make<void>()
    const first = yield* limiter
      .stream("meridian", 1, Stream.fromEffect(held(order, "stream", gate)))
      .pipe(Stream.runDrain, Effect.forkChild({ startImmediately: true }))
    const second = yield* limiter
      .run(
        "meridian",
        1,
        Effect.sync(() => order.push("second")),
      )
      .pipe(Effect.forkChild({ startImmediately: true }))
    expect(order).toEqual(["stream"])
    yield* Fiber.interrupt(first)
    yield* Fiber.join(second)
    expect(order).toEqual(["stream", "second"])
  }),
)

it.effect("lets a child call on the same provider run once the parent's response has ended", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    // The parent's step reads its response inside the gate, then runs its tool, which waits on a child, outside it.
    const child = Effect.fnUntraced(function* () {
      return yield* limiter.run(
        "meridian",
        1,
        Effect.sync(() => order.push("child")),
      )
    })
    yield* limiter
      .stream("meridian", 1, Stream.fromEffect(Effect.sync(() => order.push("parent response"))))
      .pipe(Stream.runDrain)
    yield* child()
    expect(order).toEqual(["parent response", "child"])
  }),
)

it.effect("applies the limit a later waiter asks with", () =>
  Effect.gen(function* () {
    const limiter = yield* ProviderConcurrency.Service
    const order: string[] = []
    const gate = yield* Deferred.make<void>()
    const owner = yield* limiter
      .run("meridian", 1, held(order, "owner", gate))
      .pipe(Effect.forkChild({ startImmediately: true }))
    // A config reload raised the cap to 2, so this waiter starts beside the owner.
    yield* limiter.run(
      "meridian",
      2,
      Effect.sync(() => order.push("raised")),
    )
    expect(order).toEqual(["owner", "raised"])
    yield* Deferred.succeed(gate, undefined)
    yield* Fiber.join(owner)
  }),
)
