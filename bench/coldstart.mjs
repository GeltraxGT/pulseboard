// PulseBoard cold-start bench: time to first visible board (issue #3).
//
// Modes (same server, same 30-task board, fresh client each run):
//  legacy    — pre-fix page: HTML, then CSS+app.js, then the module
//              graph app.js imports (client.js, crypto.mjs, then
//              protocol.js), then WS connect + piggyback hello snapshot.
//              First paint = HTML+CSS (header only, empty board).
//  bootstrap — fixed page: modulepreload hints fetch the whole graph in
//              parallel with app.js; skeleton paints with the HTML;
//              HTTP bootstrap races the WS connect, first snapshot wins.
//  sw-repeat — repeat visit: shell + last snapshot served from the
//              service-worker cache (modelled as an in-process cache
//              populated by a prior bootstrap visit; the seed render is
//              local, network revalidation happens after and is not
//              counted). Limit: real Cache Storage + SW startup cost
//              on a phone is not modelled; treat as a floor.
//
// Shaping: userspace TCP proxy, one shared token-bucket downlink +
// RTT/2 fixed delay each direction on actual wire bytes (pattern from
// the restless repo bench/lownet.mjs). Not tc/netem: no congestion
// control, retransmission, jitter or radio behaviour. Profiles match
// restless lownet: 2G 50 kbps/300 ms, 3G 400 kbps/150 ms, loopback.
//
// PB_COLD_PHASE=before|after merges this run into coldstart-results.json
// under that key, so before/after numbers come from real runs of each
// codebase state. Run: node bench/coldstart.mjs
import { createServer as netServer, connect as netConnect } from "node:net";
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import WebSocket from "ws";
import { RestlessClient } from "../vendor/restless/client.js";
import { createPulseBoard, applyAction } from "../src/server.mjs";

const PROFILES = [
  { name: "loopback", kbps: 0, rttMs: 0, runs: 5 },
  { name: "3g", kbps: 400, rttMs: 150, runs: 3 },
  { name: "2g", kbps: 50, rttMs: 300, runs: 3 },
];
const SHELL = ["/style.css", "/app.js", "/vendor/restless/client.js",
  "/vendor/restless/protocol.js", "/src/crypto.mjs"];
const median = (a) => [...a].sort((x, y) => x - y)[Math.floor(a.length / 2)];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Shared-link shaper: all connections share one token bucket per
// direction (a phone has one radio, not one per socket).
class Shaper {
  constructor(kbps, delayMs) {
    this.rateBps = kbps ? (kbps * 1000) / 8 : Infinity;
    this.delayMs = delayMs; this.nextFree = 0;
  }
  push(buf, sink, dead) {
    let off = 0;
    while (off < buf.length) {
      const slice = Buffer.from(buf.subarray(off, off + 1024)); off += slice.length;
      const now = Date.now();
      const start = Math.max(now, this.nextFree);
      const txMs = this.rateBps === Infinity ? 0 : (slice.length / this.rateBps) * 1000;
      this.nextFree = start + txMs;
      setTimeout(() => { if (!dead()) { try { sink.write(slice); } catch {} } },
        start + txMs + this.delayMs - now);
    }
  }
}
async function shapedProxy(targetPort, profile) {
  const down = new Shaper(profile.kbps, profile.rttMs / 2);
  const up = new Shaper(profile.kbps, profile.rttMs / 2);
  const state = { wireDown: 0, sockets: new Set() };
  const server = netServer((client) => {
    const upstream = netConnect(targetPort, "127.0.0.1");
    const pair = { client, upstream, dead: false };
    state.sockets.add(pair);
    upstream.on("data", (d) => { state.wireDown += d.length; down.push(d, client, () => pair.dead); });
    client.on("data", (d) => up.push(d, upstream, () => pair.dead));
    const kill = () => { pair.dead = true; state.sockets.delete(pair); };
    client.on("close", () => { kill(); upstream.destroy(); });
    upstream.on("close", () => { kill(); client.destroy(); });
    client.on("error", () => {}); upstream.on("error", () => {});
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return { port: server.address().port, state,
    close() { for (const p of state.sockets) { p.dead = true; p.client.destroy(); p.upstream.destroy(); } server.close(); } };
}

const app = createPulseBoard(); const serverPort = await app.listen(0);
app.http.keepAliveTimeout = 120000; // 2G transfers outlive the 5 s default
for (let i = 0; i < 30; i++)
  applyAction("task.create", { room: "cold", title: `Task ${i} with a realistic title`, assignee: "team" }, "seed");

async function fetchAll(base, paths) {
  await Promise.all(paths.map(async (p) => {
    const res = await fetch(base + p, { headers: { "accept-encoding": "gzip" } });
    await res.arrayBuffer();
  }));
}
function firstBoard(base, { bootstrap }) {
  return new Promise((resolve, reject) => {
    const c = new RestlessClient(`${base.replace("http", "ws")}/restless`,
      { token: "cold", WebSocketImpl: WebSocket, bootstrap, reconnect: false });
    const to = setTimeout(() => { c.close(); reject(new Error("firstBoard timeout")); }, 60000);
    c.live("board", { room: "cold" }, (d) => {
      if (d?.tasks?.length >= 30) { clearTimeout(to); c.close(); resolve(); }
    });
    c.connect().catch(() => {});
  });
}

async function runMode(profile, mode, cache) {
  const proxy = await shapedProxy(serverPort, profile);
  const base = `http://127.0.0.1:${proxy.port}`;
  try {
    if (mode === "sw-repeat") {
      // Seed render from cache only; no network on the visible path.
      const t0 = performance.now();
      const snap = JSON.parse(cache.snapshot);
      const html = cache.shell["/"];
      if (!html.includes("PulseBoard") || snap.snapshots[0].data.tasks.length < 30)
        throw new Error("cache seed incomplete");
      return { firstPaintMs: Math.round(performance.now() - t0),
        firstBoardMs: Math.round(performance.now() - t0), wireDownBytes: 0 };
    }
    const t0 = performance.now();
    const htmlRes = await fetch(base + "/", { headers: { "accept-encoding": "gzip" } });
    const html = await htmlRes.text();
    let firstPaintMs;
    if (mode === "bootstrap") {
      firstPaintMs = performance.now() - t0; // skeleton is in the HTML
      await fetchAll(base, SHELL); // modulepreload: graph in parallel
    } else {
      await fetchAll(base, ["/style.css", "/app.js"]);
      firstPaintMs = performance.now() - t0; // header paints, board empty
      await fetchAll(base, ["/vendor/restless/client.js", "/src/crypto.mjs"]);
      await fetchAll(base, ["/vendor/restless/protocol.js"]);
    }
    await firstBoard(base, { bootstrap: mode === "bootstrap" });
    const out = { firstPaintMs: Math.round(firstPaintMs),
      firstBoardMs: Math.round(performance.now() - t0),
      wireDownBytes: proxy.state.wireDown,
      skeletonInHtml: html.includes("skeleton") };
    // Populate the modelled SW cache for the repeat-visit mode.
    if (mode === "bootstrap" && cache) {
      cache.shell = { "/": html };
      const res = await fetch(`http://127.0.0.1:${serverPort}/restless/bootstrap`, {
        method: "POST", headers: { "content-type": "application/json", authorization: "Bearer cold" },
        body: JSON.stringify({ token: "cold", subscriptions: [{ id: "s1", query: "board", args: { room: "cold" } }] }) });
      cache.snapshot = res.ok ? await res.text() : null;
    }
    return out;
  } finally { proxy.close(); await sleep(30); }
}

const phase = process.env.PB_COLD_PHASE || "after";
const results = {};
for (const profile of PROFILES) {
  results[profile.name] = {};
  const cache = { shell: {}, snapshot: null };
  for (const mode of ["legacy", "bootstrap", "sw-repeat"]) {
    if (mode === "sw-repeat" && !cache.snapshot) {
      results[profile.name][mode] = { skipped: "no cached snapshot (bootstrap endpoint unavailable in this phase)" };
      continue;
    }
    const runs = [];
    for (let i = 0; i < profile.runs; i++) runs.push(await runMode(profile, mode, cache));
    results[profile.name][mode] = {
      runs: profile.runs,
      firstPaintMs: median(runs.map((r) => r.firstPaintMs)),
      firstBoardMs: median(runs.map((r) => r.firstBoardMs)),
      wireDownBytes: median(runs.map((r) => r.wireDownBytes)),
      ...(runs[0].skeletonInHtml !== undefined ? { skeletonInHtml: runs[0].skeletonInHtml } : {}),
    };
    console.log(profile.name, mode, JSON.stringify(results[profile.name][mode]));
  }
}
await app.close();

const file = new URL("coldstart-results.json", import.meta.url);
const all = existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : {};
all.workload = "30-task board, fresh client per run, median; shared-link userspace shaping (not tc/netem)";
all[phase] = results;
writeFileSync(file, JSON.stringify(all, null, 2) + "\n");
console.log(`wrote bench/coldstart-results.json phase=${phase}`);
process.exit(0);
