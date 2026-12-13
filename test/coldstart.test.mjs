// Cold-start integration tests (issue #3): HTTP bootstrap endpoint,
// bootstrap-only client render, gzip/cache headers, and static wiring
// (skeleton, preloads, SW registration, cache-key sync app.js <-> sw.js).
import test from "node:test"; import assert from "node:assert";
import { readFileSync } from "node:fs";
import WebSocket from "ws";
import { RestlessClient } from "../vendor/restless/client.js";
import { createPulseBoard } from "../src/server.mjs";

const read = (p) => readFileSync(new URL(p, import.meta.url), "utf8");
const waitFor = async (fn, ms = 4000) => { const t = Date.now();
  while (!fn()) { if (Date.now() - t > ms) throw new Error("timeout"); await new Promise(r => setTimeout(r, 25)); } };

test("POST /restless/bootstrap returns a snapshot; unauthenticated is 401", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  const body = { subscriptions: [{ id: "s1", query: "board", args: { room: "lobby" } }] };
  const res = await fetch(`http://127.0.0.1:${port}/restless/bootstrap`, {
    method: "POST", headers: { "content-type": "application/json", authorization: "Bearer alice" },
    body: JSON.stringify({ token: "alice", ...body }) });
  assert.equal(res.status, 200);
  const json = await res.json();
  assert.equal(json.type, "bootstrap");
  assert.equal(json.snapshots.length, 1);
  assert.ok(Array.isArray(json.snapshots[0].data.tasks));
  assert.equal(typeof json.snapshots[0].rev, "number");

  const anon = await fetch(`http://127.0.0.1:${port}/restless/bootstrap`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify(body) });
  assert.equal(anon.status, 401);
});

test("client renders from HTTP bootstrap alone (socket unreachable)", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  // WS points at a dead port; only the bootstrap URL is real. If data
  // arrives, it came over HTTP racing (here: replacing) the socket.
  const c = new RestlessClient("ws://127.0.0.1:1/restless", {
    token: "alice", WebSocketImpl: WebSocket, reconnect: false,
    bootstrap: { url: `http://127.0.0.1:${port}/restless/bootstrap` },
  });
  let board;
  c.live("board", { room: "lobby" }, (d) => { board = d; });
  c.connect().catch(() => {});
  await waitFor(() => board);
  assert.ok(board.tasks.length >= 1, "board rendered from bootstrap snapshot");
  c.close();
});

test("shell assets are gzipped with revalidation headers; HTML/SW no-cache", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  // Raw http: fetch would transparently decompress and hide wire size.
  const { get } = await import("node:http");
  const js = await new Promise((resolve, reject) => {
    get({ host: "127.0.0.1", port, path: "/vendor/restless/client.js",
      headers: { "accept-encoding": "gzip" } }, (res) => {
      let n = 0; res.on("data", (c) => { n += c.length; });
      res.on("end", () => resolve({ headers: res.headers, wire: n }));
    }).on("error", reject);
  });
  assert.equal(js.headers["content-encoding"], "gzip");
  assert.match(js.headers["cache-control"], /stale-while-revalidate/);
  assert.ok(js.wire < 20000, `client.js gzipped on the wire (${js.wire} B, raw ~44 KB)`);

  for (const p of ["/", "/sw.js"]) {
    const res = await fetch(`http://127.0.0.1:${port}${p}`);
    assert.equal(res.status, 200, p);
    assert.equal(res.headers.get("cache-control"), "no-cache", p);
    await res.text();
  }
});

test("static wiring: skeleton, preloads, bootstrap, SW, synced cache keys", () => {
  const html = read("../public/index.html");
  assert.match(html, /class="cols skeleton"/, "loading skeleton in initial HTML");
  assert.match(html, /aria-busy="true"/);
  for (const href of ["/app.js", "/vendor/restless/client.js",
    "/vendor/restless/protocol.js", "/src/crypto.mjs"])
    assert.ok(html.includes(`rel="modulepreload" href="${href}"`), `modulepreload ${href}`);
  assert.ok(html.includes('rel="preload" href="/style.css" as="style"'));

  const app = read("../public/app.js");
  // Integrated with issue #4: lobby boots from the CDN Edge snapshot,
  // other rooms keep the HTTP bootstrap racing WS.
  assert.match(app, /bootstrap: roomName !== "lobby"/, "HTTP bootstrap racing WS enabled (non-lobby)");
  assert.match(app, /edgeBoot: roomName === "lobby"/, "Edge snapshot boot enabled (lobby)");
  assert.match(app, /serviceWorker\.register\("\/sw\.js"\)/, "SW registered");

  const sw = read("../public/sw.js");
  // app.js hardcodes the resolved name; sw.js builds it from VERSION.
  assert.ok(app.includes("pulseboard-snapshot-v1"), "app snapshot cache name");
  assert.match(sw, /const VERSION = "v1"/, "sw version matches app cache name");
  assert.ok(sw.includes("pulseboard-snapshot-${VERSION}"), "sw snapshot cache name");
  for (const src of [app, sw])
    assert.ok(src.includes("/__snapshot/board?room="), "snapshot key synced");
  assert.match(sw, /pulseboard-shell-\$\{VERSION\}/, "versioned shell cache");
});
