// Cold public load bench (issue #4): before = stateful socket snapshot
// (welcome + full board over WS, uncacheable, per viewer); after =
// Edge latest-pointer snapshot identity / gzip / br, then a cached
// revalidation (304). 100-task lobby. Loopback; body bytes counted at
// the socket/HTTP body, headers excluded. modelledWireMs is labelled
// bytes/link-rate arithmetic, not a WAN measurement. Run: npm run bench:cdn
import WebSocket from "ws";
import { request } from "node:http";
import { writeFileSync } from "node:fs";
import { RestlessClient } from "../vendor/restless/client.js";
import { createPulseBoard, applyAction } from "../src/server.mjs";

const app = createPulseBoard(); const port = await app.listen(0);
for (let i = 0; i < 100; i++)
  applyAction("task.create", { room: "lobby", title: `Task ${i} with a realistic title`, assignee: "team" }, "seed");
await app.restless.publish();
const median = (a) => [...a].sort((x, y) => x - y)[Math.floor(a.length / 2)];
const round = (n, d = 2) => Math.round(n * 10 ** d) / 10 ** d;

// --- before: cold socket load (median of 10 fresh clients) ---
async function socketColdLoad() {
  let bytes = 0;
  class CountingWS extends WebSocket {
    constructor(u) { super(u); this.addEventListener("message", (e) => bytes += Buffer.byteLength(e.data)); }
  }
  const t0 = performance.now();
  const c = new RestlessClient(`ws://127.0.0.1:${port}/restless`,
    { token: "cold-viewer", WebSocketImpl: CountingWS });
  let board;
  c.live("board", { room: "lobby" }, (d) => board = d);
  await c.connect();
  while (!board) await new Promise(r => setTimeout(r, 2));
  const ms = performance.now() - t0;
  c.close();
  return { bytes, ms };
}
const socketRuns = [];
for (let i = 0; i < 10; i++) socketRuns.push(await socketColdLoad());
const socketCold = { bytes: median(socketRuns.map(r => r.bytes)), medianMs: round(median(socketRuns.map(r => r.ms))) };

// --- after: Edge snapshot cold + revalidated ---
const path = `/edge/latest/board?args=${encodeURIComponent(JSON.stringify({ room: "lobby" }))}`;
function get(headers) {
  return new Promise((resolve, reject) => {
    const t0 = performance.now();
    const req = request({ host: "127.0.0.1", port, path, headers }, (res) => {
      let bytes = 0;
      res.on("data", (c) => bytes += c.length);
      res.on("end", () => resolve({ status: res.statusCode, bytes, ms: performance.now() - t0,
        etag: res.headers.etag, encoding: res.headers["content-encoding"] ?? "identity" }));
    });
    req.on("error", reject); req.end();
  });
}
async function measure(headers, runs = 50) {
  const first = await get(headers);
  const times = []; let last = first;
  for (let i = 0; i < runs; i++) { last = await get(headers); times.push(last.ms); }
  return { ...last, firstHitMs: round(first.ms), medianMs: round(median(times)) };
}
const identity = await measure({});
const gzip = await measure({ "accept-encoding": "gzip" });
const br = await measure({ "accept-encoding": "gzip, deflate, br" });
const revalidated = await measure({ "accept-encoding": "gzip, deflate, br", "if-none-match": br.etag });

// True interactive cold load after: br snapshot (wire bytes above) +
// whatever the socket still sends for diff catch-up.
async function edgeBootColdLoad() {
  let wsBytes = 0;
  class CountingWS extends WebSocket {
    constructor(u) { super(u); this.addEventListener("message", (e) => wsBytes += Buffer.byteLength(e.data)); }
  }
  const t0 = performance.now();
  const c = new RestlessClient(`ws://127.0.0.1:${port}/restless`, {
    token: "cold-viewer", WebSocketImpl: CountingWS,
    edgeBoot: { snapshotUrl: `http://127.0.0.1:${port}/edge/latest/{query}?args={args}` },
  });
  let board;
  c.live("board", { room: "lobby" }, (d) => board = d);
  await c.connect();
  while (!board || board.public) await new Promise(r => setTimeout(r, 2));
  const ms = performance.now() - t0;
  c.close();
  return { wsBytes, ms };
}
const bootRuns = [];
for (let i = 0; i < 10; i++) bootRuns.push(await edgeBootColdLoad());
const bootWsBytes = median(bootRuns.map(r => r.wsBytes));
const bootMedianMs = round(median(bootRuns.map(r => r.ms)));
await app.close();

const wire = (bytes, kbps) => round((bytes * 8) / kbps, 1);
const row = (bytes, medianMs, extra = {}) => ({
  bodyBytes: bytes, medianLoopbackMs: medianMs,
  vsSocketCold: `${round((1 - bytes / socketCold.bytes) * 100, 1)}% smaller`,
  modelledWireMs: { "400kbps": wire(bytes, 400), "1.6Mbps": wire(bytes, 1600) },
  ...extra,
});
const results = {
  workload: "cold public load, 100-task lobby board, loopback, body bytes only (headers excluded)",
  beforeSocketColdLoad: row(socketCold.bytes, socketCold.medianMs,
    { note: "welcome + full snapshot over a fresh stateful socket; uncacheable, paid per viewer" }),
  afterEdgeIdentity: row(identity.bytes, identity.medianMs, { firstHitMs: identity.firstHitMs }),
  afterEdgeGzip: row(gzip.bytes, gzip.medianMs, { firstHitMs: gzip.firstHitMs }),
  afterEdgeBr: row(br.bytes, br.medianMs, { firstHitMs: br.firstHitMs }),
  afterEdgeCachedRevalidate304: row(revalidated.bytes, revalidated.medianMs,
    { status: revalidated.status, note: "repeat viewer revalidates the latest pointer; immutable /edge/<hash> chunks skip the origin entirely for a year" }),
  afterEdgeBootInteractiveColdLoad: row(br.bytes + bootWsBytes, bootMedianMs,
    { edgeBrBytes: br.bytes, socketCatchupBytes: bootWsBytes,
      note: "br snapshot + socket welcome/diff catch-up to full board; snapshot half is shared-cacheable across viewers, socket half is not" }),
  notes: "Socket snapshots already use in-band zlib frame compression, so identity Edge bytes lose to the socket — compression + cacheability is what makes the CDN path win. modelledWireMs is arithmetic at labelled link rates, not measured WAN time. Edge snapshot is the public projection (no presence/note envelopes), so it is also smaller than the socket snapshot before compression.",
};
writeFileSync(new URL("cdn-results.json", import.meta.url), JSON.stringify(results, null, 2) + "\n");
console.log(JSON.stringify(results, null, 2));
process.exit(0);
