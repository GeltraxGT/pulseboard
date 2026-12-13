// PulseBoard server: Restless live board + REST baseline + static app.
import { createServer } from "node:http";
import { gzipSync } from "node:zlib";
import { readFile } from "node:fs/promises";
import { extname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";
import { createRestlessServer } from "../vendor/restless/server.js";

const root = fileURLToPath(new URL("..", import.meta.url));
const COLUMNS = ["todo", "doing", "done"];
let seq = 0;
const id = (p) => `${p}-${++seq}-${Math.random().toString(36).slice(2, 7)}`;

export function makeState() {
  return { rooms: { lobby: {
    name: "lobby",
    tasks: [
      { id: "t-1", title: "Ship Restless pilot", column: "doing", assignee: "Geltrax" },
      { id: "t-2", title: "Measure payload on 2G", column: "todo", assignee: "" },
      { id: "t-3", title: "Write encryption docs", column: "done", assignee: "Jelly" },
    ],
    activity: [{ id: "a-0", text: "Board created", ts: Date.now() }],
    notes: [], // E2E envelopes only: {id, author, envelope, ts} — no plaintext
    presence: {},
  } } };
}
export const state = makeState();
const room = (name = "lobby") => (state.rooms[name] ??= {
  name, tasks: [], activity: [], notes: [], presence: {} });
const act = (r, text) => { r.activity.unshift({ id: id("a"), text, ts: Date.now() }); r.activity.length = Math.min(r.activity.length, 30); };

export function applyAction(name, args = {}, user = "anon") {
  const r = room(args.room);
  switch (name) {
    case "task.create": {
      const t = { id: id("t"), title: String(args.title || "Untitled").slice(0, 120),
        column: COLUMNS.includes(args.column) ? args.column : "todo", assignee: String(args.assignee || "") };
      r.tasks.push(t); act(r, `${user} created “${t.title}”`); return t;
    }
    case "task.move": {
      const t = r.tasks.find((x) => x.id === args.id); if (!t) throw new Error("task not found");
      if (!COLUMNS.includes(args.column)) throw new Error("bad column");
      t.column = args.column; act(r, `${user} moved “${t.title}” → ${args.column}`); return t;
    }
    case "task.assign": {
      const t = r.tasks.find((x) => x.id === args.id); if (!t) throw new Error("task not found");
      t.assignee = String(args.assignee || "").slice(0, 40);
      act(r, `${user} assigned “${t.title}” to ${t.assignee || "nobody"}`); return t;
    }
    case "note.add": {
      const e = args.envelope;
      if (!e || e.v !== 1 || typeof e.ct !== "string" || typeof e.salt !== "string" || typeof e.iv !== "string")
        throw new Error("note.add requires an E2E envelope — plaintext refused");
      const n = { id: id("n"), author: user, envelope: e, ts: Date.now() };
      r.notes.unshift(n); act(r, `${user} posted an encrypted note`); return { id: n.id };
    }
    case "presence.join":
      r.presence[user] = Date.now(); act(r, `${user} joined`); return { online: Object.keys(r.presence) };
    default: throw new Error(`unknown action ${name}`);
  }
}

export function createPulseBoard() {
  const restless = createRestlessServer({
    auth: (token) => (token ? { id: String(token).slice(0, 40) } : null),
  });
  restless.live("board", (args) => structuredClone(room(args?.room)));
  for (const name of ["task.create", "task.move", "task.assign", "note.add", "presence.join"])
    restless.action(name, (args, ctx) => applyAction(name, args, ctx.user?.id ?? "anon"));

  const MIME = { ".html": "text/html", ".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css", ".json": "application/json", ".png": "image/png", ".gif": "image/gif", ".svg": "image/svg+xml" };
  const http = createServer(async (req, res) => {
    const url = new URL(req.url, "http://x");
    try {
      // Cold start (issue #3): HTTP snapshot bootstrap racing the WS
      // connect. attach() only handles the upgrade, so the bootstrap
      // POST must be routed here first (it returns false off-path).
      if (await restless.handleBootstrap(req, res)) return;
      // REST baseline (bench comparison + curl debugging)
      if (url.pathname === "/api/board") {
        const body = JSON.stringify(room(url.searchParams.get("room") || "lobby"));
        res.writeHead(200, { "content-type": "application/json" }); return res.end(body);
      }
      if (url.pathname === "/api/action" && req.method === "POST") {
        let raw = ""; for await (const c of req) raw += c;
        const { name, args, user } = JSON.parse(raw);
        const result = applyAction(name, args, user || "rest");
        restless.publish();
        res.writeHead(200, { "content-type": "application/json" });
        return res.end(JSON.stringify({ result }));
      }
      if (url.pathname === "/healthz") { res.writeHead(200); return res.end("ok"); }
      // static: / -> public/index.html, /vendor/*, /src/crypto.mjs
      let rel = url.pathname === "/" ? "public/index.html"
        : url.pathname.startsWith("/vendor/") || url.pathname === "/src/crypto.mjs"
          ? url.pathname.slice(1) : "public" + url.pathname;
      rel = normalize(rel);
      if (rel.startsWith("..")) { res.writeHead(403); return res.end(); }
      const data = await readFile(join(root, rel));
      // Cold start: gzip text shell assets (client.js+protocol.js are
      // ~62 KB raw) and let caches/SW revalidate instead of refetching.
      // HTML and the service worker itself are always revalidated.
      const type = MIME[extname(rel)] || "application/octet-stream";
      const headers = { "content-type": type, vary: "accept-encoding",
        "cache-control": rel.endsWith(".html") || rel.endsWith("sw.js")
          ? "no-cache" : "public, max-age=300, stale-while-revalidate=86400" };
      if (data.length > 1024 && /text|javascript|json/.test(type)
          && /\bgzip\b/.test(req.headers["accept-encoding"] || "")) {
        const gz = gzipSync(data);
        if (gz.length < data.length) {
          res.writeHead(200, { ...headers, "content-encoding": "gzip" });
          return res.end(gz);
        }
      }
      res.writeHead(200, headers);
      res.end(data);
    } catch (e) { res.writeHead(e.code === "ENOENT" ? 404 : 400); res.end(String(e.message || e)); }
  });
  restless.attach(http, "/restless");
  return { http, restless,
    listen: (port = 4732) => new Promise((r) => http.listen(port, () => r(http.address().port))),
    close: () => new Promise((r) => { restless.close?.(); http.close(() => r()); }) };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const app = createPulseBoard();
  const port = await app.listen(Number(process.env.PORT || 4732));
  console.log(`PulseBoard http://localhost:${port}  (open in two browsers)`);
}
