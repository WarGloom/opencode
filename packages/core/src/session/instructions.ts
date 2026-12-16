export * as SessionInstructions from "./instructions.js"

import type { PlatformPath } from "path"
import { createPatch } from "diff"
import { Context, Effect, Layer, Option, Ref, Result, Schema } from "effect"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { FSUtil } from "@opencode/util/fs-util"
import { comparablePathKey, containsDirectory, sameDirectory } from "@opencode/util/path"
import { Bus } from "../bus.js"
import { Database } from "../database/database.js"
import { KeyedMutex } from "../effect/keyed-mutex.js"
import { Environment } from "../environment/index.js"
import { EnvironmentPath } from "../environment/path.js"
import type { FileAccess } from "../file-access.js"
import { InstructionDiscovery } from "../instruction-discovery.js"
import { Instructions } from "../instructions/index.js"
import { Location } from "../location.js"
import { Permission } from "../permission.js"
import { SessionEvent } from "./event.js"
import { MessageDecodeError } from "./error.js"
import { SessionSchema } from "./schema.js"
import { previouslyInjected, references } from "./instruction-ledger.js"
import { InstructionState } from "./instruction-state.js"

// Guidance belongs in context; a file this large is not guidance, so it is skipped instead of crowding out history.
export const MAX_BYTES = 512 * 1024
const decoder = new TextDecoder()
const key = Instructions.Key.make("core/session-instructions")
const codec = Schema.toCodecJson(Schema.Array(InstructionDiscovery.File))
const decodeFiles = Schema.decodeUnknownOption(codec)

export interface Interface {
  readonly discover: (input: {
    readonly sessionID: SessionSchema.ID
    readonly target: FileAccess.Target
    readonly workingDirectory: { readonly absolute: string; readonly environment: Environment.Interface }
    readonly isDirectory: boolean
    readonly complete?: string
  }) => Effect.Effect<void, MessageDecodeError>
  readonly source: (input: {
    readonly sessionID: SessionSchema.ID
    readonly policy: Permission.Policy.Policy
  }) => Effect.Effect<Instructions.List>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/SessionInstructions") {}

/** Walks upward from `start` via `rules`, stopping inclusively at `stop` (when given) or the filesystem root. */
export function ancestors(start: string, stop: string | undefined, rules: PlatformPath): string[] {
  const dirs: string[] = []
  let current = start
  while (true) {
    dirs.push(current)
    if (stop !== undefined && sameDirectory(current, stop)) break
    const parent = rules.dirname(current)
    if (parent === current) break
    current = parent
  }
  return dirs
}

export const readFile = (
  environment: Pick<Environment.Interface, "files" | "available">,
  target: string,
  displayPath = target,
): Effect.Effect<InstructionDiscovery.File | Instructions.Unavailable | undefined> =>
  !environment.available
    ? Effect.undefined
    : // One bounded read follows symlinks and rejects oversized targets before decoding.
      Effect.result(environment.files.read(target, { offset: 0, length: MAX_BYTES + 1 })).pipe(
        Effect.map((file) => {
          if (Result.isFailure(file))
            return file.failure._tag === "Environment.Failed" && !isAccessDenied(file.failure.cause)
              ? Instructions.unavailable
              : undefined
          if (file.success.info.size > MAX_BYTES || file.success.bytes.byteLength > MAX_BYTES) return undefined
          return new InstructionDiscovery.File({
            path: displayPath,
            content: decoder.decode(file.success.bytes),
          })
        }),
      )

/** Reads candidate paths in priority order; returns the first found file, `unavailable`, or `undefined`. */
const readFirst = (
  environment: Pick<Environment.Interface, "files" | "available">,
  targets: ReadonlyArray<string>,
  formatPath: (filepath: string) => string = (filepath) => filepath,
): Effect.Effect<InstructionDiscovery.File | Instructions.Unavailable | undefined> =>
  Effect.forEach(targets, (target) => readFile(environment, target, formatPath(target)), {
    concurrency: "unbounded",
  }).pipe(Effect.map((outcomes) => outcomes.find((outcome) => outcome !== undefined)))

/** Walks upward through `environment.files`, picking the highest-priority instruction file per directory. */
export const discoverUp = Effect.fn("SessionInstructions.discoverUp")(function* (options: {
  readonly environment: Pick<Environment.Interface, "files" | "path" | "available">
  readonly start: string
  readonly stop?: string
  readonly names: ReadonlyArray<string>
  readonly exclude?: ReadonlySet<string>
  readonly formatPath?: (filepath: string) => string
}) {
  const outcomes = yield* Effect.forEach(
    ancestors(options.start, options.stop, options.environment.path),
    (dir) =>
      readFirst(
        options.environment,
        options.names
          .map((name) => options.environment.path.join(dir, name))
          .filter((target) => !options.exclude?.has(target)),
        options.formatPath,
      ),
    { concurrency: "unbounded" },
  )
  return {
    files: outcomes.filter((item): item is InstructionDiscovery.File => item instanceof InstructionDiscovery.File),
    unavailable: outcomes.some((item) => item === Instructions.unavailable),
  }
})

const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const bus = yield* Bus.Service
    const database = yield* Database.Service
    const environment = yield* Environment.Service
    const fs = yield* FSUtil.Service
    const location = yield* Location.Service
    const discovery = yield* InstructionDiscovery.Service
    const db = database.db
    const directory = environment.local
      ? yield* fs.resolve(location.directory)
      : environment.path.resolve(location.directory)
    const root = environment.local
      ? yield* fs.resolve(location.project.directory)
      : environment.path.resolve(location.project.directory)
    // In-memory claim guards concurrent same-step reads; released on settle so compaction/revert re-injects.
    const inFlight = yield* Ref.make<Map<SessionSchema.ID, Set<string>>>(new Map())
    const readHashes = yield* Ref.make<Map<string, Instructions.Hash>>(new Map())
    const retaining = KeyedMutex.makeUnsafe<SessionSchema.ID>()

    const discover = Effect.fn("SessionInstructions.discover")(function* (input: Parameters<Interface["discover"]>[0]) {
      if (!discovery.project) return
      const names = InstructionDiscovery.filenames(discovery)
      const targetEnv = input.target.environment
      // Skip external reads on this Location's environment; paired-machine reads still walk their ancestors.
      if (targetEnv.id === environment.id && input.target.externalDirectory !== undefined) return
      const rules = targetEnv.path
      const resolve = (value: string) => (targetEnv.local ? fs.resolve(value) : Effect.succeed(rules.resolve(value)))
      // Stop exclusive of the active cwd on the target environment and (on this Location's
      // environment) the Location root, both already covered by initial/cwd instructions.
      // For paired-machine reads inside that machine's home directory, stop inclusively at home.
      const cwd =
        targetEnv.id === input.workingDirectory.environment.id
          ? rules.resolve(input.workingDirectory.absolute)
          : undefined
      const exclusiveStop = cwd !== undefined ? yield* resolve(cwd) : undefined
      const locationDir = targetEnv.id === environment.id ? rules.resolve(location.directory) : undefined
      const resolvedLocation = locationDir !== undefined ? directory : undefined
      // Walk the lexical read path so an in-project symlink into another tree stops at the cwd or
      // Location root instead of climbing above the link target. Canonicalize only the deepest
      // matching anchor prefix (e.g. macOS /var -> /private/var or a symlinked project root).
      const lexical = rules.resolve(input.target.absolute)
      const anchors: ReadonlyArray<readonly [string, string]> = targetEnv.local
        ? [
            ...(cwd !== undefined && exclusiveStop !== undefined ? [[cwd, exclusiveStop] as const] : []),
            ...(locationDir !== undefined && resolvedLocation !== undefined
              ? [[locationDir, resolvedLocation] as const]
              : []),
            ...(targetEnv.id === environment.id ? [[rules.resolve(location.project.directory), root] as const] : []),
          ]
        : []
      const anchor = anchors
        .filter(([prefix]) => containsDirectory(prefix, lexical))
        .sort((a, b) => b[0].length - a[0].length)[0]
      const targetPath =
        anchor !== undefined && !sameDirectory(anchor[0], anchor[1])
          ? rules.resolve(anchor[1], rules.relative(anchor[0], lexical))
          : lexical
      const start = input.isDirectory ? targetPath : rules.dirname(targetPath)
      const resolved = yield* resolve(input.target.absolute)
      if (
        input.complete !== undefined &&
        resolvedLocation !== undefined &&
        exclusiveStop !== undefined &&
        containsDirectory(exclusiveStop, resolved)
      )
        yield* retain(input.sessionID, resolved, input.complete)
      const home =
        targetEnv.id !== environment.id && targetEnv.home
          ? yield* targetEnv.home.pipe(Effect.catchCause(() => Effect.undefined))
          : undefined
      const resolvedHome = home ? yield* resolve(home) : undefined
      const inclusiveStop =
        resolvedHome !== undefined && containsDirectory(resolvedHome, start) ? resolvedHome : undefined
      const format = (filepath: string) =>
        targetEnv.id === environment.id ? filepath : EnvironmentPath.format(targetEnv.id, filepath)
      const isExcluded = (dir: string) =>
        (exclusiveStop !== undefined && containsDirectory(dir, exclusiveStop)) ||
        (resolvedLocation !== undefined && containsDirectory(dir, resolvedLocation))
      const walked: string[] = []
      let current = start
      while (true) {
        if (isExcluded(current) || (targetEnv.local && isExcluded(yield* resolve(current)))) break
        walked.push(current)
        if (inclusiveStop !== undefined && sameDirectory(current, inclusiveStop)) break
        const parent = rules.dirname(current)
        if (parent === current) break
        current = parent
      }
      // If the read file itself is the top-priority instruction in its directory, skip that directory so we
      // neither re-inject it nor fall back to CLAUDE.md in the same directory.
      const dirs = walked
        .filter((dir) => input.isDirectory || names.length === 0 || !sameDirectory(rules.join(dir, names[0]), targetPath))
        .map((dir) => ({ dir, key: normalizeKey(format(dir)) }))
      if (dirs.length === 0) return

      const claimed = yield* Ref.modify(inFlight, (map) => {
        const existing = map.get(input.sessionID) ?? new Set<string>()
        const newlyClaimed = dirs.filter((entry) => !existing.has(entry.key))
        if (newlyClaimed.length === 0) return [newlyClaimed, map]
        const next = new Map(map)
        next.set(input.sessionID, new Set([...existing, ...newlyClaimed.map((entry) => entry.key)]))
        return [newlyClaimed, next]
      })
      if (claimed.length === 0) return

      yield* Effect.gen(function* () {
        const local = targetEnv.id === environment.id && environment.local
        const ledger = yield* references(db, input.sessionID)
        const admitted = local ? yield* InstructionState.currentValue(db, input.sessionID, key) : undefined
        const restored = Option.getOrElse(decodeFiles(admitted), () => []).map((file) => file.path)
        const priorPaths = [...(local ? ledger.retained : []), ...ledger.visible, ...restored]
        const alreadyInjected = new Set(priorPaths.map(normalizeKey))
        // Skip already-injected files and lower-priority fallbacks before hitting the wire, while still
        // probing higher-priority names (e.g. a newly created AGENTS.md above a previously injected CLAUDE.md).
        const pending = claimed
          .map((entry) => {
            const injected = names.findIndex((name) =>
              alreadyInjected.has(normalizeKey(format(rules.join(entry.dir, name)))),
            )
            return (injected < 0 ? names : names.slice(0, injected))
              .map((name) => rules.join(entry.dir, name))
              .filter((target) => input.isDirectory || !sameDirectory(target, targetPath))
          })
          .filter((targets) => targets.length > 0)
        if (pending.length === 0) return
        const outcomes = yield* Effect.forEach(pending, (targets) => readFirst(targetEnv, targets, format), {
          concurrency: "unbounded",
        })
        const found = outcomes.filter(
          (item): item is InstructionDiscovery.File => item instanceof InstructionDiscovery.File,
        )
        if (found.length === 0) return
        // Deduplicate local files by resolved target so two symlinked paths to the same AGENTS.md inject once.
        const readable =
          targetEnv.local && targetEnv.id === environment.id
            ? yield* Effect.gen(function* () {
                const seen = new Set(
                  (yield* Effect.forEach(
                    priorPaths.filter((entry) => !EnvironmentPath.parse(entry)),
                    (entry) => fs.resolve(entry),
                    { concurrency: "unbounded" },
                  )).map(normalizeKey),
                )
                const unique: InstructionDiscovery.File[] = []
                for (const file of found) {
                  const key = normalizeKey(yield* fs.resolve(file.path))
                  if (seen.has(key)) continue
                  seen.add(key)
                  unique.push(file)
                }
                return unique
              })
            : found
        if (readable.length === 0) return
        // `source` renders a retained file only when its target is a recognized file inside the Location.
        const retains =
          local &&
          (yield* Effect.forEach(readable, (file) => fs.resolve(file.path))).every(
            (target) => containsDirectory(directory, target) && recognized(target),
          )
        // Publish directly rather than through Session.synthetic to avoid a LocationServiceMap layer cycle.
        yield* bus.publish(SessionEvent.Synthetic, {
          sessionID: input.sessionID,
          text: InstructionDiscovery.render(readable),
          description: `Loaded ${readable.map((file) => describePath(root, file.path, environment.path)).join(", ")}`,
          metadata: {
            instruction: { paths: readable.map((file) => file.path), ...(retains ? { retained: true } : {}) },
          },
        })
        if (retains)
          yield* Ref.update(
            readHashes,
            (current) =>
              new Map([
                ...current,
                ...readable.map(
                  (file) => [`${input.sessionID}:${file.path}`, Instructions.hash(file.content)] as const,
                ),
              ]),
          )
      }).pipe(
        Effect.ensuring(
          Ref.update(inFlight, (map) => {
            const existing = map.get(input.sessionID)
            if (!existing) return map
            const keys = new Set(claimed.map((entry) => entry.key))
            const remaining = new Set([...existing].filter((key) => !keys.has(key)))
            const next = new Map(map)
            if (remaining.size === 0) {
              next.delete(input.sessionID)
              return next
            }
            next.set(input.sessionID, remaining)
            return next
          }),
        ),
      )
    })

    const recognized = (file: string) =>
      InstructionDiscovery.filenames(discovery).includes(environment.path.basename(file))
    const eligible = (paths: readonly string[], ambient: readonly InstructionDiscovery.File[]) => {
      if (!environment.local || !discovery.project) return []
      const supplied = new Set(ambient.map((file) => normalizeKey(file.path)))
      return paths.filter(
        (file) => containsDirectory(directory, file) && recognized(file) && !supplied.has(normalizeKey(file)),
      )
    }

    const retain = Effect.fn("SessionInstructions.retain")(function* (
      sessionID: SessionSchema.ID,
      filepath: string,
      complete: string,
    ) {
      if (!environment.local || !recognized(filepath) || !containsDirectory(directory, filepath)) return
      const ambient = yield* discovery.list()
      if (!Array.isArray(ambient) || eligible([filepath], ambient).length === 0) return
      yield* retaining.withLock(sessionID)(
        Effect.gen(function* () {
          const retained = (yield* references(db, sessionID)).retained
          if ([...retained].some((file) => normalizeKey(file) === normalizeKey(filepath))) return
          const file = yield* readFile(environment, filepath)
          if (!(file instanceof InstructionDiscovery.File)) return
          const page = file.content.replace(/\r(?=\n|$)/g, "").replace(/\n$/, "")
          if (file.content !== complete && page !== complete) return
          const name = describePath(root, file.path, environment.path)
          yield* bus.publish(SessionEvent.Synthetic, {
            sessionID,
            text: `Retained instruction files for this Session: ${name}`,
            description: `Retained ${name}`,
            metadata: { instruction: { paths: [file.path], retained: true } },
          })
          yield* Ref.update(readHashes, (current) =>
            new Map(current).set(`${sessionID}:${file.path}`, Instructions.hash(file.content)),
          )
        }),
      )
    })

    const source = Effect.fn("SessionInstructions.source")(function* (input: Parameters<Interface["source"]>[0]) {
      const ledger = yield* references(db, input.sessionID).pipe(Effect.orDie)
      const paths = new Set([...ledger.retained, ...ledger.legacy.flatMap((row) => row.instruction.paths)])
      const canRead = (file: string) =>
        Permission.Policy.evaluate(
          input.policy,
          "read",
          environment.path.relative(directory, file).replaceAll("\\", "/"),
        ).effect !== "deny"
      const ambient = paths.size > 0 ? yield* discovery.list() : []
      const allowed = eligible([...paths], Array.isArray(ambient) ? ambient : []).filter(canRead)
      const active = yield* previouslyInjected(db, input.sessionID).pipe(Effect.orDie)
      const hashes = yield* Ref.updateAndGet(
        readHashes,
        (current) =>
          new Map(
            [...current].filter(
              ([key]) => !key.startsWith(`${input.sessionID}:`) || active.has(key.slice(input.sessionID.length + 1)),
            ),
          ),
      )
      const supplied = new Map(
        allowed.flatMap((path) => {
          const hash = hashes.get(`${input.sessionID}:${path}`)
          return hash === undefined ? [] : [[path, hash] as const]
        }),
      )
      // Forks inherit newest epoch values, but may precede the retained reference.
      const renderable = (files: ReadonlyArray<InstructionDiscovery.File>) =>
        files.filter((file) => allowed.includes(file.path))
      return Instructions.make<ReadonlyArray<InstructionDiscovery.File>>({
        key,
        codec,
        read: Effect.gen(function* () {
          if (!environment.local || paths.size === 0 || !discovery.project) return []
          if (!Array.isArray(ambient)) return Instructions.unavailable
          const files = yield* Effect.forEach(allowed, (path) =>
            Effect.gen(function* () {
              const canonical = yield* fs.realPath(path).pipe(
                Effect.catchIf(
                  (error) => error.reason._tag === "NotFound" || FSUtil.isAccessDenied(error),
                  () => Effect.undefined,
                ),
              )
              if (canonical === undefined || !containsDirectory(directory, canonical) || !recognized(canonical)) return
              if (!canRead(canonical)) return
              return yield* readFile(environment, canonical, path)
            }),
          )
          if (files.some((file) => file === Instructions.unavailable)) return Instructions.unavailable
          const current = new Map(
            files.flatMap((file) => (file instanceof InstructionDiscovery.File ? [[file.path, file] as const] : [])),
          )
          const proven = new Set(
            ledger.legacy.flatMap((row) => {
              const shown = row.instruction.paths.flatMap((path) => current.get(path) ?? [])
              return shown.length === row.instruction.paths.length && InstructionDiscovery.render(shown) === row.text
                ? row.instruction.paths.filter((path) => !ledger.visible.has(path))
                : []
            }),
          )
          return [...current.values()].filter((file) => ledger.retained.has(file.path) || proven.has(file.path))
        }).pipe(Effect.orElseSucceed(() => Instructions.unavailable)),
        render: {
          initial: (files) => render(renderable(files)),
          changed: (before, after) => changed(before, after, supplied),
        },
      }).map((source) => ({
        ...source,
        initial: (value: Schema.Json) =>
          allowed.length === 0 || (Array.isArray(value) && value.length === 0) ? undefined : source.initial(value),
      }))
    })

    return Service.of({ discover, source })
  }),
)

function isAccessDenied(cause: unknown) {
  return (
    cause !== null &&
    typeof cause === "object" &&
    "code" in cause &&
    (cause.code === "EPERM" || cause.code === "EACCES")
  )
}

function normalizeKey(filepath: string) {
  const parsed = EnvironmentPath.parse(filepath)
  return parsed ? `${parsed.environment}:${comparablePathKey(parsed.path)}` : comparablePathKey(filepath)
}

function describePath(root: string, filepath: string, rules: PlatformPath) {
  return !EnvironmentPath.parse(filepath) && containsDirectory(root, filepath)
    ? rules.relative(root, filepath)
    : filepath
}

const render = (files: ReadonlyArray<InstructionDiscovery.File>) => {
  if (files.length === 0) return "No session instruction files are retained."
  const firstPath = new Map<string, string>()
  return files
    .map((file) => {
      const prior = firstPath.get(file.content)
      if (prior !== undefined)
        return [
          `Instructions from: ${file.path}`,
          `The text of this file is identical to the text shown above for ${prior} in this list. Apply that text here, at this file's position.`,
          "A later update applies only to the file it names; a file without its own update keeps this text.",
        ].join("\n")
      firstPath.set(file.content, file.path)
      return `Instructions from: ${file.path}\n${file.content}`
    })
    .join("\n\n")
}

function changed(
  previous: ReadonlyArray<InstructionDiscovery.File>,
  current: ReadonlyArray<InstructionDiscovery.File>,
  supplied: ReadonlyMap<string, Instructions.Hash>,
) {
  const changes = Instructions.diffByKey(
    previous,
    current,
    (file) => file.path,
    (before, after) => before.content !== after.content,
  )
  const parts = [
    ...changes.removed.map((file) => `The instructions from ${file.path} no longer apply.`),
    // The complete native read already supplied the added file's body.
    ...changes.added.map((file) =>
      supplied.get(file.path) === Instructions.hash(file.content)
        ? `The instructions from ${file.path} now apply for this Session.`
        : `New instructions apply from:\n${render([file])}`,
    ),
    ...changes.changed.map(({ previous: before, current: after }) => {
      const patch = createPatch(after.path, before.content, after.content, "", "", { context: 3 })
      const diff = [
        `The instructions from ${after.path} changed. Here's the diff:`,
        "```diff",
        patch.slice(patch.indexOf("@@")).trimEnd(),
        "```",
      ].join("\n")
      const replacement = `The instructions changed:\n${render([after])}`
      return diff.length < replacement.length ? diff : replacement
    }),
  ]
  return parts.length === 0 ? undefined : parts.join("\n\n")
}

export const node = makeLocationNode({
  service: Service,
  layer,
  deps: [Bus.node, Database.node, Environment.node, FSUtil.node, InstructionDiscovery.node, Location.node],
})
