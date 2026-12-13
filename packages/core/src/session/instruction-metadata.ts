export * as InstructionMetadata from "./instruction-metadata.js"

import { Option, Schema } from "effect"

const Metadata = Schema.Struct({
  instruction: Schema.Struct({
    paths: Schema.Array(Schema.String),
    retained: Schema.optional(Schema.Literal(true)),
  }),
})

const decode = Schema.decodeUnknownOption(Metadata)

export const instruction = (metadata: unknown) => Option.getOrUndefined(decode(metadata))?.instruction

export const withoutInstruction = (metadata: Record<string, unknown>) =>
  Object.fromEntries(Object.entries(metadata).filter(([key]) => key !== "instruction"))
