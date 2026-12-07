import { EOL } from "os"
import { Effect, Option } from "effect"
import { Service, ServiceDrain } from "@opencode/client/effect/service"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { ServiceConfig } from "../../../services/service-config"

export default Runtime.handler(
  Commands.commands.service.commands.stop,
  Effect.fn("cli.service.stop")(function* (input) {
    // No explicit daemon shutdown: stopping without a handoff drops the daemon's owner, which stops it with its processes.
    yield* Service.stop({
      file: yield* ServiceConfig.registrationFile(),
      drain: Option.getOrUndefined(input.drain),
      pty: input.handoff ? "handoff" : undefined,
      report: input.drainReport
        ? (status) => process.stderr.write(`${new Date().toISOString()} ${ServiceDrain.describe(status)}${EOL}`)
        : undefined,
    })
  }),
)
