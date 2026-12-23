import type { Effect, Schema } from "effect"
import type { StorageScanOptions, StorageScanResult } from "../storage.js"

export interface StorageDomain {
  readonly get: (key: string) => Effect.Effect<Schema.Json | undefined>
  readonly set: (key: string, value: Schema.Json) => Effect.Effect<void>
  readonly remove: (key: string) => Effect.Effect<void>
  /** Move a record only if it still matches the value read by the caller. Replaces the destination. */
  readonly move?: (input: { readonly from: string; readonly to: string; readonly expected: Schema.Json }) => Effect.Effect<boolean>
  readonly scan: (options: StorageScanOptions) => Effect.Effect<StorageScanResult>
}
