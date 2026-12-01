export * as SessionDrain from "./drain.js"

import { Clock, Context, Deferred, Duration, Effect, Exit, Layer } from "effect"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { SessionSchema } from "./schema.js"

/** What a step in flight is doing: receiving its model response, or running only the tool calls of that response. */
export type Phase = "streaming" | "tools"

export interface InFlight {
  readonly sessionID: SessionSchema.ID
  readonly phase: Phase
}

export interface Status {
  readonly id: string
  /** `draining` while a step is in flight, `drained` once none is, `expired` when the limit passed first. */
  readonly state: "draining" | "drained" | "expired"
  /** The steps that keep the drain waiting; empty once drained. */
  readonly inFlight: ReadonlyArray<InFlight>
}

/** A request answers within this time, so a client polls instead of holding one connection for the whole drain. */
export const POLL = Duration.seconds(5)
/** A drain nobody asked about for this long is released: a client that died or gave up never holds steps for long. */
export const LEASE = Duration.seconds(30)

export interface Interface {
  /**
   * Runs one model step. While a drain is engaged the step does not start: the Session waits at this boundary
   * until the drain is released, or until shutdown interrupts it like any other suspended execution. `held` tells the
   * step that it waited, so it can read state that changed meanwhile.
   */
  readonly step: <A, E, R>(
    input: { readonly sessionID: SessionSchema.ID },
    effect: (held: boolean) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E, R>
  /** Records whether the Session's step in flight still receives its model response. */
  readonly phase: (sessionID: SessionSchema.ID, phase: Phase) => Effect.Effect<void>
  /**
   * Runs `effect`, which waits for the Session to go idle. Called from a step (a tool of it), the step is recorded as
   * waiting for the Session; once that Session is held, a step that only runs tools no longer keeps a drain waiting,
   * because its wait cannot end before the stop. Waits from outside a step, such as background job observers, count
   * for nothing.
   */
  readonly awaiting: <A, E, R>(
    sessionID: SessionSchema.ID,
    effect: Effect.Effect<A, E, R>,
    /** The waiting Session when the wait runs outside its step's fibers, as a plugin's does. */
    waiter?: SessionSchema.ID,
  ) => Effect.Effect<A, E, R>
  /**
   * Starts a drain, or continues the one in progress, and answers within `POLL`. A drain stops new steps and waits
   * for the steps in flight. Once none is in flight it stays engaged, so the caller can stop the process at a safe
   * boundary. When `timeout` passes first, or no request arrives for `LEASE`, it is released and steps continue.
   * Pass the `id` of an earlier answer to read that drain's outcome after it ended.
   */
  readonly request: (input: { readonly id?: string; readonly timeout: Duration.Input }) => Effect.Effect<Status>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/SessionDrain") {}

/** The Session whose step the current fiber belongs to; its tool fibers inherit it. */
const CurrentStep = Context.Reference<SessionSchema.ID | undefined>("@opencode/SessionDrain/CurrentStep", {
  defaultValue: () => undefined,
})

type Drain = {
  readonly id: string
  readonly deadline: number
  lease: number
  state: Status["state"]
  /** A caller read `drained` and may be stopping the server now, so held steps stay held until the stop or the lease. */
  reported: boolean
  inFlight: ReadonlyArray<InFlight>
  readonly released: Deferred.Deferred<void>
}

export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const scope = yield* Effect.scope
    const steps = new Map<SessionSchema.ID, { phase: Phase }>()
    const held = new Set<SessionSchema.ID>()
    // Open waits keyed by the waiting step's Session, then by the Session it waits for.
    const awaited = new Map<SessionSchema.ID, Map<SessionSchema.ID, number>>()
    let current: Drain | undefined
    let previous: Drain | undefined
    let changed = Deferred.makeUnsafe<void>()
    const notify = () => {
      Deferred.doneUnsafe(changed, Exit.void)
      changed = Deferred.makeUnsafe<void>()
    }

    // A step whose response has ended only runs tools. When one of those tools waits for a held Session, or for a step
    // that is itself blocked that way, the step must not keep the drain waiting: stopping it ends only the wait, and the
    // held Session resumes after the restart like the step's own Session. Any other step stays in flight.
    const pending = () => {
      const blocked = new Set<SessionSchema.ID>()
      const waitsForStopped = (sessionID: SessionSchema.ID) =>
        [...(awaited.get(sessionID)?.keys() ?? [])].some((target) => held.has(target) || blocked.has(target))
      for (let grew = true; grew; ) {
        grew = false
        for (const [sessionID, step] of steps) {
          if (blocked.has(sessionID) || step.phase !== "tools" || !waitsForStopped(sessionID)) continue
          blocked.add(sessionID)
          grew = true
        }
      }
      return [...steps].flatMap(([sessionID, step]) => (blocked.has(sessionID) ? [] : [{ sessionID, phase: step.phase }]))
    }

    const release = (drain: Drain) => {
      if (current === drain) current = undefined
      previous = drain
      Deferred.doneUnsafe(drain.released, Exit.void)
      notify()
    }

    const supervise = Effect.fnUntraced(function* (drain: Drain) {
      while (true) {
        const signal = changed
        const now = yield* Clock.currentTimeMillis
        // A drained drain is checked again: a step left out for its held child can start streaming in a retry. Once a
        // caller read `drained` it stays drained, so the stop it is sending does not meet released steps.
        drain.inFlight = pending()
        const state = drain.inFlight.length === 0 || drain.reported ? "drained" : "draining"
        if (state !== drain.state) {
          drain.state = state
          notify()
          continue
        }
        if (state === "draining" && now >= drain.deadline) {
          drain.state = "expired"
          return release(drain)
        }
        if (now >= drain.lease) return release(drain)
        const wake = Math.min(drain.state === "draining" ? drain.deadline : drain.lease, drain.lease)
        yield* Deferred.await(signal).pipe(Effect.timeoutOption(Duration.millis(wake - now)))
      }
    })

    const settled = (drain: Drain): Effect.Effect<void> =>
      Effect.suspend(() => (drain.state !== "draining" ? Effect.void : Deferred.await(changed).pipe(Effect.andThen(settled(drain)))))

    const status = (drain: Drain): Status => ({ id: drain.id, state: drain.state, inFlight: drain.inFlight })

    return Service.of({
      step: (input, effect) =>
        Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            let waited = false
            while (current !== undefined) {
              waited = true
              const drain = current
              held.add(input.sessionID)
              notify()
              yield* restore(Deferred.await(drain.released)).pipe(
                Effect.ensuring(
                  Effect.sync(() => {
                    held.delete(input.sessionID)
                    notify()
                  }),
                ),
              )
            }
            steps.set(input.sessionID, { phase: "streaming" })
            notify()
            return yield* restore(effect(waited)).pipe(
              Effect.provideService(CurrentStep, input.sessionID),
              Effect.ensuring(
                Effect.sync(() => {
                  steps.delete(input.sessionID)
                  notify()
                }),
              ),
            )
          }),
        ),
      phase: (sessionID, phase) =>
        Effect.sync(() => {
          const step = steps.get(sessionID)
          if (step === undefined || step.phase === phase) return
          step.phase = phase
          notify()
        }),
      awaiting: (sessionID, effect, caller) =>
        Effect.gen(function* () {
          const waiter = caller ?? (yield* CurrentStep)
          if (waiter === undefined || waiter === sessionID) return yield* effect
          return yield* Effect.acquireUseRelease(
            Effect.sync(() => {
              const targets = awaited.get(waiter) ?? new Map<SessionSchema.ID, number>()
              targets.set(sessionID, (targets.get(sessionID) ?? 0) + 1)
              awaited.set(waiter, targets)
              notify()
            }),
            () => effect,
            () =>
              Effect.sync(() => {
                const targets = awaited.get(waiter)
                const count = (targets?.get(sessionID) ?? 1) - 1
                if (count > 0) targets?.set(sessionID, count)
                else targets?.delete(sessionID)
                if (targets?.size === 0) awaited.delete(waiter)
                notify()
              }),
          )
        }),
      request: Effect.fn("SessionDrain.request")(function* (input) {
        const now = yield* Clock.currentTimeMillis
        if (current === undefined && input.id !== undefined && previous?.id === input.id) return status(previous)
        let drain = current
        if (drain === undefined) {
          drain = {
            id: crypto.randomUUID(),
            deadline: now + Duration.toMillis(Duration.fromInputUnsafe(input.timeout)),
            lease: now + Duration.toMillis(LEASE),
            state: "draining",
            reported: false,
            inFlight: pending(),
            released: Deferred.makeUnsafe<void>(),
          }
          current = drain
          yield* supervise(drain).pipe(Effect.forkIn(scope))
        } else drain.lease = now + Duration.toMillis(LEASE)
        yield* settled(drain).pipe(Effect.timeoutOption(POLL))
        if (drain.state === "drained") drain.reported = true
        return status(drain)
      }),
    })
  }),
)

export const node = makeGlobalNode({ service: Service, layer, deps: [] })
