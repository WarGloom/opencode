import type { Schema } from "effect"
import type { StorageScanOptions, StorageScanResult } from "../storage.js"

export interface StorageDomain {
  readonly get: (key: string) => Promise<Schema.Json | undefined>
  readonly set: (key: string, value: Schema.Json) => Promise<void>
  readonly remove: (key: string) => Promise<void>
  /** Move a record only if it still matches the value read by the caller. Replaces the destination. */
  readonly move?: (input: { readonly from: string; readonly to: string; readonly expected: Schema.Json }) => Promise<boolean>
  readonly scan: (options: StorageScanOptions) => Promise<StorageScanResult>
}
