// Persistence write-latency bench: applyAction cost in-memory vs
// write-through JSON vs write-through SQLite, same 100-task board.
// Mutations are task.assign (board size stays constant), so the
// persisted document size is stable. Loopback/local disk; fsync cost
// is filesystem-dependent — read as overhead order-of-magnitude.
// Run: npm run bench:persist
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { applyAction, initPersistence, state } from "../src/server.mjs";
import { loadSqlite } from "../src/store.mjs";

const room = "bench-persist";
for (let i = 0; i < 100; i++)
  applyAction("task.create", { room, title: `Task ${i} with a realistic title`, assignee: "team" }, "seed");
const taskId = state.rooms[room].tasks[0].id;
const docBytes = Buffer.byteLength(JSON.stringify(state.rooms[room]));

const N = 300;
function measure(label) {
  const samples = [];
  for (let i = 0; i < N; i++) {
    const t0 = performance.now();
    applyAction("task.assign", { room, id: taskId, assignee: i % 2 ? "alice" : "bob" }, "bench");
    samples.push(performance.now() - t0);
  }
  samples.sort((a, b) => a - b);
  const at = (q) => Math.round(samples[Math.floor(q * (N - 1))] * 1000) / 1000;
  return { label, medianMs: at(0.5), p95Ms: at(0.95) };
}

const results = { workload: `task.assign x${N}, 100-task board, write-through + fsync per mutation`,
  node: process.version, roomBytes: docBytes, backends: [] };
results.backends.push(measure("memory"));

for (const kind of ["json", "sqlite"]) {
  if (kind === "sqlite" && !loadSqlite()) {
    results.backends.push({ label: "sqlite", skipped: `node:sqlite unavailable on ${process.version}` });
    continue;
  }
  const dir = mkdtempSync(join(tmpdir(), "pulseboard-bench-"));
  initPersistence({ dataDir: dir, kind, force: true });
  // initPersistence loaded the (empty) store over our seeded board;
  // re-seed the same shape so document size matches the memory run.
  if (!state.rooms[room]) {
    for (let i = 0; i < 100; i++)
      applyAction("task.create", { room, title: `Task ${i} with a realistic title`, assignee: "team" }, "seed");
  }
  results.backends.push(measure(kind));
  rmSync(dir, { recursive: true, force: true });
}
const mem = results.backends[0].medianMs;
for (const b of results.backends.slice(1))
  if (b.medianMs !== undefined) b.medianOverheadMs = Math.round((b.medianMs - mem) * 1000) / 1000;
results.notes = "Median/p95 per mutation incl. serialize + fsync (json: temp+fsync+rename+dir fsync; " +
  "sqlite: WAL synchronous=FULL upsert). Local disk in this environment; " +
  "absolute numbers move with the filesystem, overhead ratio is the point.";
writeFileSync(new URL("persist-results.json", import.meta.url),
  JSON.stringify(results, null, 2) + "\n");
console.log(JSON.stringify(results, null, 2));
