// PulseBoard server: Restless live board + CDN-native public read path
// (Edge auto-publish, issue #4) + REST baseline + static app.
import { createServer } from "node:http";
import { createHash, randomBytes } from "node:crypto";
import { gzipSync } from "node:zlib";
import { readFile } from "node:fs/promises";
import { extname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";
import { createRestlessServer } from "../vendor/restless/server.js";
import { createEdge, createEdgeAutoPublisher } from "../vendor/restless/edge.js";
import { openStore, resolveDataDir, toDocument } from "./store.mjs";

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

// --- Persistence (opt-in per process; see src/store.mjs) ---
// `npm start` enables it (PULSEBOARD_DATA_DIR / PULSEBOARD_STORE env).
// In-process use (tests, bench) stays in-memory unless createPulseBoard
// or initPersistence is given a dataDir — so test runs never leak state
// into each other or into ./data. Single-process pilot: one store.
let store = null;
let storeDir = null;
export function persistenceInfo() {
  return store ? { backend: store.backend, dataDir: storeDir, file: store.file }
               : { backend: "memory", dataDir: null, file: null };
}
function persist() { if (store) store.save(toDocument(state, seq)); }
export function initPersistence({ dataDir, kind, force = false } = {}) {
  const dir = dataDir ?? resolveDataDir();
  if (store && !force) {
    if (dir === storeDir) return persistenceInfo();
    throw new Error(`persistence already initialised at ${storeDir}; ` +
      "single-process pilot supports one data dir per process");
  }
  store?.close();
  store = openStore({ dataDir: dir, kind: kind ?? process.env.PULSEBOARD_STORE ?? "auto" });
  storeDir = store ? dir : null;
  if (store) {
    const loaded = store.load();
    if (loaded) {
      state.rooms = loaded.rooms;
      seq = Math.max(seq, loaded.seq);
    } else {
      persist(); // first run / recovered-from-quarantine: write the seed
    }
  }
  return persistenceInfo();
}

const room = (name = "lobby") => {
  if (!state.rooms[name]) {
    state.rooms[name] = { name, tasks: [], activity: [], notes: [], presence: {} };
    persist(); // a created room survives restart even before any action
  }
  return state.rooms[name];
};
const act = (r, text) => { r.activity.unshift({ id: id("a"), text, ts: Date.now() }); r.activity.length = Math.min(r.activity.length, 30); };

function applyActionInner(name, args = {}, user = "anon") {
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

// The public projection published to the CDN edge (issue #4): same shape
// as the live board so the client can boot-render it, minus what must
// not be public — presence (who is online now), encrypted-note
// envelopes (ciphertext stays inside the room), and "joined" activity.
// The socket diff-catch-up after boot adds the full state back.
export function publicBoard(r) {
  return {
    name: r.name,
    tasks: structuredClone(r.tasks),
    activity: structuredClone(r.activity.filter((a) => !a.text.endsWith(" joined"))),
    notes: [],
    presence: {},
    public: true,
  };
}
export const PUBLIC_ROOM = "lobby";

export function applyAction(name, args = {}, user = "anon") {
  if (!store) return applyActionInner(name, args, user);
  // Write-through: persist before acknowledging. On any failure
  // (validation or disk), roll memory back so it never diverges
  // silently from what is on disk.
  const snapshot = structuredClone(state.rooms);
  const seqBefore = seq;
  try {
    const result = applyActionInner(name, args, user);
    persist();
    return result;
  } catch (e) {
    state.rooms = snapshot;
    seq = seqBefore;
    throw e;
  }
}

export function createPulseBoard(opts = {}) {
  if (opts.dataDir || opts.store) initPersistence({ dataDir: opts.dataDir, kind: opts.store });
  // Edge chunks are HMAC-signed; the secret never leaves the server.
  // Default is per-boot random (chunks are in-memory anyway, so a
  // restart already invalidates them); set PULSEBOARD_EDGE_SECRET to
  // pin it across restarts / share it with a CDN origin verifier.
  const edge = createEdge({
    secret: process.env.PULSEBOARD_EDGE_SECRET || randomBytes(32).toString("hex"),
  });
  const edgeHandler = edge.handler();
  const restless = createRestlessServer({
    auth: (token) => (token ? { id: String(token).slice(0, 40) } : null),
    edge: createEdgeAutoPublisher(edge),
  });
  restless.live("board",
    (args, ctx) => ctx.sessionId === "edge"
      ? publicBoard(room(args?.room))
      : structuredClone(room(args?.room)),
    {
      public: true,
      publicArgs: [{ room: PUBLIC_ROOM }],
      // Only the lobby is public. The edge evaluates with an anonymous
      // ctx (sessionId "edge"); rejecting it here means no snapshot is
      // ever published for other rooms, however active they are.
      authorize: (ctx, args) =>
        ctx.sessionId !== "edge" || (args?.room || PUBLIC_ROOM) === PUBLIC_ROOM,
    });
  for (const name of ["task.create", "task.move", "task.assign", "note.add", "presence.join"])
    restless.action(name, (args, ctx) => applyAction(name, args, ctx.user?.id ?? "anon"));

  const MIME = { ".html": "text/html", ".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css", ".json": "application/json", ".png": "image/png", ".gif": "image/gif", ".svg": "image/svg+xml" };
  const http = createServer(async (req, res) => {
    const url = new URL(req.url, "http://x");
    try {
      // CDN-native public read path: signed snapshot chunks.
      // /edge/latest/board?args={"room":"lobby"} revalidates (ETag/304,
      // br/gzip); /edge/<hash> is immutable + long-cached. A CDN can
      // sit in front of both; the socket stays the write/live path.
      if (url.pathname.startsWith("/edge/")) return edgeHandler(req, res);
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
      // Static shell: gzip text assets (issue #3) + strong ETag
      // revalidation (issue #4), per-encoding so a shared cache never
      // mixes gzip/identity under one validator. HTML and the service
      // worker itself are always revalidated.
      const type = MIME[extname(rel)] || "application/octet-stream";
      const headers = { "content-type": type, vary: "accept-encoding",
        "cache-control": rel.endsWith(".html") || rel.endsWith("sw.js")
          ? "no-cache" : "public, max-age=300, stale-while-revalidate=86400" };
      let body = data, encoding = null;
      if (data.length > 1024 && /text|javascript|json/.test(type)
          && /\bgzip\b/.test(req.headers["accept-encoding"] || "")) {
        const gz = gzipSync(data);
        if (gz.length < data.length) { body = gz; encoding = "gzip"; }
      }
      const hash = createHash("sha256").update(data).digest("hex");
      headers.etag = encoding ? `"${hash}-${encoding}"` : `"${hash}"`;
      if (encoding) headers["content-encoding"] = encoding;
      if (req.headers["if-none-match"] === headers.etag) {
        res.writeHead(304, headers); return res.end();
      }
      res.writeHead(200, { ...headers, "content-length": body.length });
      res.end(req.method === "HEAD" ? undefined : body);
    } catch (e) { res.writeHead(e.code === "ENOENT" ? 404 : 400); res.end(String(e.message || e)); }
  });
  restless.attach(http, "/restless");
  return { http, restless, edge,
    listen: (port = 4732) => new Promise((r) => http.listen(port, () => r(http.address().port))),
    close: () => new Promise((r) => { restless.close?.(); http.close(() => r()); }) };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const info = initPersistence();
  const app = createPulseBoard();
  const port = await app.listen(
    process.env.PORT !== undefined ? Number(process.env.PORT) : 4732);
  console.log(`PulseBoard http://localhost:${port}  (open in two browsers)`);
  console.log(info.backend === "memory"
    ? "[pulseboard] persistence: memory only (PULSEBOARD_STORE=memory)"
    : `[pulseboard] persistence: ${info.backend} at ${info.file}`);
  for (const sig of ["SIGTERM", "SIGINT"]) process.on(sig, async () => {
    await app.close();
    store?.close(); // checkpoint WAL; every write was already fsynced
    process.exit(0);
  });
}
