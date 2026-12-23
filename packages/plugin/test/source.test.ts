import { expect, spyOn, test } from "bun:test"
import { mkdtemp, realpath, rm, utimes, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import path from "node:path"
import { pathToFileURL } from "node:url"
import { createPluginSources } from "../src/source.js"
import { prepareSource } from "../src/source.bun.js"

async function fixture() {
  const directory = await realpath(await mkdtemp(path.join(tmpdir(), "opencode-plugin-source-")))
  return { directory, [Symbol.asyncDispose]: () => rm(directory, { recursive: true, force: true }) }
}

test("shares the scan but tracks and loads independently for four Locations", async () => {
  await using temp = await fixture()
  const file = path.join(temp.directory, "index.js")
  await writeFile(file, "export default 1")
  const watches = Array.from({ length: 4 }, () => new Set<string>())
  const sources = watches.map((files) =>
    createPluginSources(async (file) => {
      files.add(file)
    }),
  )
  const scan = spyOn(Bun.Transpiler.prototype, "scan")
  try {
    const loads = await Promise.all(sources.map((source) => source.read(pathToFileURL(file).href)))
    expect(scan).toHaveBeenCalledTimes(1)
    expect(watches.map((files) => [...files])).toEqual(watches.map(() => [file]))
    expect(new Set(loads.map((load) => load.version)).size).toBe(4)
  } finally {
    scan.mockRestore()
    for (const source of sources) source.dispose()
  }
})

test.each(["entrypoint", "dependency"] as const)("rescans a same-size edited and reverted %s", async (target) => {
  await using temp = await fixture()
  const entry = path.join(temp.directory, "index.js")
  const edited = target === "entrypoint" ? entry : path.join(temp.directory, "dep.js")
  if (target === "dependency") await writeFile(entry, 'import "./dep.js"')
  await writeFile(path.join(temp.directory, "a.js"), "export {}")
  await writeFile(path.join(temp.directory, "b.js"), "export {}")
  const modified = new Date("2026-01-01T00:00:00Z")
  const scan = spyOn(Bun.Transpiler.prototype, "scan")
  try {
    for (const [index, name] of ["a", "b", "a"].entries()) {
      await writeFile(edited, `import "./${name}.js"`)
      await utimes(edited, modified, modified)
      const tracked = new Set<string>()
      await prepareSource(pathToFileURL(entry).href, (file) => tracked.add(file))
      expect(tracked.has(path.join(temp.directory, `${name}.js`))).toBe(true)
      expect(tracked.has(path.join(temp.directory, name === "a" ? "b.js" : "a.js"))).toBe(false)
      expect(
        scan.mock.calls.filter(([source]) => source === 'import "./a.js"' || source === 'import "./b.js"'),
      ).toHaveLength(index + 1)
    }
  } finally {
    scan.mockRestore()
  }
})
