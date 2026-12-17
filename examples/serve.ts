// A static file server with HTTP Range support, for trying the examples:
//   bun examples/serve.ts [dir] [port]     (defaults: the repo root, 3000)
// Any server works if it honors Range requests (most CDNs and `npx http-server`
// do; Python's http.server doesn't).
import path from "node:path";

const root = path.resolve(process.argv[2] ?? path.join(import.meta.dir, ".."));
const port = Number(process.argv[3] ?? 3000);

Bun.serve({
  port,
  async fetch(req) {
    const pathname = decodeURIComponent(new URL(req.url).pathname);
    const file = path.join(root, pathname.endsWith("/") ? `${pathname}index.html` : pathname);
    if (!file.startsWith(root)) return new Response("forbidden", { status: 403 });
    const f = Bun.file(file);
    if (!(await f.exists())) return new Response("not found", { status: 404 });
    const m = /^bytes=(\d+)-(\d*)$/.exec(req.headers.get("range") ?? "");
    if (!m) return new Response(f);
    const lo = Number(m[1]);
    const hi = m[2] ? Number(m[2]) + 1 : f.size;
    return new Response(f.slice(lo, hi), {
      status: 206,
      headers: { "content-range": `bytes ${lo}-${hi - 1}/${f.size}`, "content-type": f.type },
    });
  },
});
console.log(`serving ${root} at http://localhost:${port}/`);
