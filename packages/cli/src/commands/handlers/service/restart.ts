import { EOL } from "os"
import { Effect, Option } from "effect"
import { Service, ServiceDrain } from "@opencode/client/effect/service"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { ServiceConfig } from "../../../services/service-config"

export default Runtime.handler(
  Commands.commands.service.commands.restart,
  Effect.fn("cli.service.restart")(function* (input) {
    const options = yield* ServiceConfig.options()
    // No explicit daemon shutdown: stopping without a handoff drops the daemon's owner, which stops it with its processes.
    // With one, the new service adopts the daemon from the handoff the stop published.
    yield* Service.stop({
      ...options,
      drain: Option.getOrUndefined(input.drain),
      pty: input.handoff ? "handoff" : undefined,
      report: input.drainReport
        ? (status) => process.stderr.write(`${new Date().toISOString()} ${ServiceDrain.describe(status)}${EOL}`)
        : undefined,
    })
    const transport = yield* Service.ensure(options)
    process.stdout.write(transport.url + EOL)
  }),
)
