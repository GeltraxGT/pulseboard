// PulseBoard payload bench: Restless diffs vs REST polling, same board.
// 100 tasks, 5 readers, 60 mutations. Loopback; wire bytes counted at
// the socket/fetch body. Run: npm run bench
import WebSocket from "ws";
import { writeFileSync } from "node:fs";
import { RestlessClient } from "../vendor/restless/client.js";
import { createPulseBoard, state, applyAction } from "../src/server.mjs";

const app = createPulseBoard(); const port = await app.listen(0);
const room = "bench";
for (let i = 0; i < 100; i++)
  applyAction("task.create", { room, title: `Task ${i} with a realistic title`, assignee: "team" }, "seed");
const median = (a) => a.sort((x, y) => x - y)[Math.floor(a.length / 2)] ?? 0;

// --- Restless readers ---
let rBytes = 0; const latencies = [];
class CountingWS extends WebSocket {
  constructor(u) { super(u); this.addEventListener("message", (e) => rBytes += Buffer.byteLength(e.data)); }
}
const readers = [], boards = [];
for (let i = 0; i < 5; i++) {
  const c = new RestlessClient(`ws://127.0.0.1:${port}/restless`,
    { token: `r${i}`, WebSocketImpl: CountingWS });
  c.live("board", { room }, (d) => boards[i] = d); readers.push(c);
}
const writer = new RestlessClient(`ws://127.0.0.1:${port}/restless`, { token: "w", WebSocketImpl: WebSocket });
await Promise.all([...readers, writer].map((c) => c.connect()));
await new Promise(r => setTimeout(r, 300));
rBytes = 0;
for (let i = 0; i < 60; i++) {
  const t0 = Date.now(), title = `Mutation ${i}`;
  await writer.call("task.create", { room, title });
  while (!boards[0]?.tasks.some((t) => t.title === title)) await new Promise(r => setTimeout(r, 1));
  latencies.push(Date.now() - t0);
}
const restlessBytesPerMutReader = Math.round(rBytes / 60 / 5);
const idleBefore = rBytes; await new Promise(r => setTimeout(r, 3000));
const restlessIdle = rBytes - idleBefore;
// reconnect replay
readers[0].disconnect(); await new Promise(r => setTimeout(r, 200));
for (let i = 0; i < 5; i++) await writer.call("task.create", { room, title: `Missed ${i}` });
const reconBefore = rBytes, tRecon = Date.now();
while (!boards[0]?.tasks.some((t) => t.title === "Missed 4")) await new Promise(r => setTimeout(r, 5));
const restlessReconnect = { ms: Date.now() - tRecon, bytesAllReaders: rBytes - reconBefore };
readers.forEach(c => c.close()); writer.close();

// --- REST polling readers (500 ms) ---
let pBytes = 0; const pLat = []; let polling = true, seen = new Set();
const pollers = Array.from({ length: 5 }, async () => {
  while (polling) {
    const res = await fetch(`http://127.0.0.1:${port}/api/board?room=${room}`);
    const text = await res.text(); pBytes += Buffer.byteLength(text);
    for (const t of JSON.parse(text).tasks) seen.add(t.title);
    await new Promise(r => setTimeout(r, 500));
  }
});
await new Promise(r => setTimeout(r, 600)); pBytes = 0;
for (let i = 0; i < 20; i++) {
  const t0 = Date.now(), title = `PollMut ${i}`; seen.delete(title);
  await fetch(`http://127.0.0.1:${port}/api/action`, { method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ name: "task.create", args: { room, title } }) });
  while (!seen.has(title)) await new Promise(r => setTimeout(r, 5));
  pLat.push(Date.now() - t0);
}
const pollingBytesPerMutReader = Math.round(pBytes / 20 / 5);
const pIdleBefore = pBytes; await new Promise(r => setTimeout(r, 3000));
const pollingIdle = pBytes - pIdleBefore;
polling = false; await Promise.allSettled(pollers);
const boardBytes = Buffer.byteLength(JSON.stringify(state.rooms[room]));
await app.close();

const results = {
  workload: "100-task board, 5 readers, mutations = task.create, loopback",
  boardSnapshotBytes: boardBytes,
  restless: { bytesPerMutationPerReader: restlessBytesPerMutReader,
    medianLatencyMs: median(latencies), idleBytes3sAllReaders: restlessIdle,
    reconnectAfter5Missed: restlessReconnect },
  restPolling500ms: { bytesPerMutationPerReader: pollingBytesPerMutReader,
    medianLatencyMs: median(pLat), idleBytes3sAllReaders: pollingIdle },
  notes: "Polling bytes/mutation depends on mutation rate vs poll interval; idle burn is the structural cost. Loopback latency; low-internet numbers in restless repo bench/lownet-results.json.",
};
writeFileSync(new URL("results.json", import.meta.url), JSON.stringify(results, null, 2));
console.log(JSON.stringify(results, null, 2));
process.exit(0);
