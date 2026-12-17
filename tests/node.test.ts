// The shared cases under Node's test runner (run with --expose-gc for the GC case).
// Needs `bun run build && bun run fixture`.
import { execFile } from "node:child_process";
import path from "node:path";
import { after, test } from "node:test";
import { fileURLToPath } from "node:url";
import { cases } from "./cases.ts";
import { cliCases } from "./cli-cases.ts";
import { localEnv } from "./local.ts";

const gcFn = (globalThis as { gc?: () => void }).gc;
const { env, server } = await localEnv(gcFn && (async () => gcFn()));
after(() => server.close());

for (const c of [...cases, ...cliCases]) test(c.name, { timeout: 60_000 }, () => c.run(env));

test("a script using an Index exits on its own (the idle worker doesn't hold the process)", async () => {
  // Async: the child queries this process's test server, which needs the event loop.
  const script = path.join(path.dirname(fileURLToPath(import.meta.url)), "exits.ts");
  const stdout = await new Promise<string>((resolve, reject) =>
    execFile(process.execPath, [script, env.indexUrl], { timeout: 20_000 }, (err, out, errOut) =>
      err ? reject(new Error(`${err.message}\n${out}${errOut}`)) : resolve(out),
    ),
  );
  if (!stdout.includes("results: ")) throw new Error(`unexpected output: ${stdout}`);
});
