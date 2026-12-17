// The shared cases under Bun's test runner. Needs `bun run build && bun run fixture`.
import { afterAll, expect, test } from "bun:test";
import path from "node:path";
import { cases } from "./cases.ts";
import { cliCases } from "./cli-cases.ts";
import { localEnv } from "./local.ts";

const { env, server } = await localEnv(async () => Bun.gc(true));
afterAll(() => server.close());

for (const c of [...cases, ...cliCases]) test(c.name, () => c.run(env), 60_000);

test("a script using an Index exits on its own (the idle worker doesn't hold the process)", async () => {
  const proc = Bun.spawn([process.execPath, path.join(import.meta.dir, "exits.ts"), env.indexUrl], {
    stdout: "pipe",
    stderr: "inherit",
  });
  const timer = setTimeout(() => proc.kill(), 20_000);
  const code = await proc.exited;
  clearTimeout(timer);
  expect(code).toBe(0);
  expect(await new Response(proc.stdout).text()).toContain("results: ");
}, 30_000);
