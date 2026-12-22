import { execFile } from "node:child_process"
import { existsSync } from "node:fs"

const place = `
scope() {
  pid=$1 weight=$2 unit=$3-$1.scope
  current() {
    IFS= read -r group < "/proc/$pid/cgroup" && [ "\${group#0::}" != "$group" ]
  }
  if [ "$weight" = 1000 ] && current &&
     IFS= read -r existing < "/sys/fs/cgroup\${group#0::}/cpu.weight" && [ "$existing" = "$weight" ]; then
    return
  fi
  busctl --user --auto-start=no --timeout=1s call org.freedesktop.systemd1 /org/freedesktop/systemd1 \
    org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' "$unit" fail \
    3 PIDs au 1 "$pid" CPUWeight t "$weight" CollectMode s inactive-or-failed 0 >/dev/null 2>&1 || return
  for attempt in 1 2 3 4 5; do
    if current && [ "\${group##*/}" = "$unit" ]; then return; fi
    sleep 0.01
  done
}
`

function available() {
  return (
    process.platform === "linux" &&
    existsSync("/bin/sh") &&
    existsSync("/sys/fs/cgroup/cgroup.controllers") &&
    (!!process.env.DBUS_SESSION_BUS_ADDRESS || existsSync(`/run/user/${process.getuid?.()}/bus`))
  )
}

export function enterServerScope(signal: AbortSignal) {
  if (!available()) return Promise.resolve()
  return new Promise<void>((resolve) => {
    execFile(
      "/bin/sh",
      ["-c", place + '\nscope "$1" 1000 opencode-server', "sh", String(process.pid)],
      { signal, timeout: 1_500 },
      () => resolve(),
    )
  })
}

export function ptyScopeCommand(command: string, args: readonly string[]) {
  if (!available()) return { command, args }
  // The launcher places its own PID before exec, so both paths start the daemon exactly once.
  return {
    command: "/bin/sh",
    args: ["-c", place + '\nscope "$$" 100 opencode-pty\nexec "$@"', "sh", command, ...args],
  }
}
