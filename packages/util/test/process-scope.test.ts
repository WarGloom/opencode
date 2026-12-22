import { expect, test } from "bun:test"
import { ptyScopeCommand } from "../src/process-scope.js"

const inspect = `
  const group = (await Bun.file("/proc/self/cgroup").text()).trim().split("0::").at(-1)
  const weight = (await Bun.file("/sys/fs/cgroup" + group + "/cpu.weight").text()).trim()
  console.log(JSON.stringify({ pid: process.pid, group, weight }))
`
const userManager =
  process.platform === "linux" &&
  Bun.which("systemctl") !== null &&
  Bun.spawnSync(["systemctl", "--user", "show", "--property=Version"], { stdout: "ignore", stderr: "ignore" }).success

test.skipIf(!userManager)(
  "the server and its PTY daemon run under separate CPU weights without changing PID",
  async () => {
    const module = JSON.stringify(new URL("../src/process-scope.ts", import.meta.url).pathname)
    const child = Bun.spawn(
      [
        process.execPath,
        "-e",
        `
    import { enterServerScope, ptyScopeCommand } from ${module}
    await enterServerScope(new AbortController().signal)
    ${inspect}
    const launch = ptyScopeCommand(process.execPath, ["-e", ${JSON.stringify(inspect)}])
    const daemon = Bun.spawn([launch.command, ...launch.args], { stdout: "inherit", stderr: "inherit" })
    console.log(JSON.stringify({ daemon: daemon.pid }))
    if (await daemon.exited !== 0) process.exit(1)
  `,
      ],
      { stdout: "pipe", stderr: "inherit" },
    )
    const text = await new Response(child.stdout).text()
    expect(await child.exited).toBe(0)
    const rows = text
      .trim()
      .split("\n")
      .map((row) => JSON.parse(row))
    const server = rows.find((row) => row.pid === child.pid)
    const daemon = rows.find((row) => row.pid === rows.find((row) => "daemon" in row)?.daemon)
    expect(server).toMatchObject({ group: expect.stringMatching(/\/opencode-server-\d+\.scope$/), weight: "1000" })
    expect(daemon).toMatchObject({ group: expect.stringMatching(/\/opencode-pty-\d+\.scope$/), weight: "100" })
  },
)

test("a failed scope attempt executes the original command once with the original arguments and environment", async () => {
  const context = process.platform === "linux" ? await Bun.file("/proc/self/cgroup").text() : ""
  const launch = ptyScopeCommand(process.execPath, [
    "-e",
    `
    const context = process.platform === "linux" ? await Bun.file("/proc/self/cgroup").text() : ""
    console.log(JSON.stringify([process.env.PROBE, process.argv[1], context]))
  `,
    "$literal",
  ])
  const child = Bun.spawn([launch.command, ...launch.args], {
    env: { ...process.env, DBUS_SESSION_BUS_ADDRESS: "unix:path=/dev/null/opencode-test-bus", PROBE: "unchanged" },
    stdout: "pipe",
    stderr: "inherit",
  })
  expect(await new Response(child.stdout).text()).toBe(JSON.stringify(["unchanged", "$literal", context]) + "\n")
  expect(await child.exited).toBe(0)
})
