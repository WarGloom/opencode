# O93: `service stop --drain` and `service restart --drain` run the TypeScript command

TypeScript: with `--drain N`, `Service.stop` first asks the registered server to drain (`POST /api/drain`): it starts
no new model step and waits up to N seconds for the steps in flight. It repeats the request until the server reports
`drained`, then stops the server as without the flag. When the server reports `expired`, or answers 404 because it
predates drains, the command fails, names what was still in flight, and leaves the server running
(`packages/client/src/service-drain.ts`).

Rust: the flags parse as in TS. With `--drain`, `opencode-native service stop` and `service restart` run the same
command line through the TypeScript CLI (`delegate::spawn`) and exit with its code. Without the flag they behave as
before (`O89-service-stop-pid`).

Reason: the drain is an opt-in for installers that restart the server, which run the TypeScript CLI. Delegating keeps
one implementation of the polling and its messages instead of a second one in `opencode-service`.
