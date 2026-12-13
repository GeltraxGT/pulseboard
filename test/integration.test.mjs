import test from "node:test"; import assert from "node:assert";
import WebSocket from "ws";
import { RestlessClient } from "../vendor/restless/client.js";
import { createPulseBoard, state } from "../src/server.mjs";
import { encryptNote, decryptNote } from "../src/crypto.mjs";

const waitFor = async (fn, ms = 4000) => { const t = Date.now();
  while (!fn()) { if (Date.now() - t > ms) throw new Error("timeout"); await new Promise(r => setTimeout(r, 25)); } };

test("two clients sync, offline queue flushes, notes stay ciphertext on server", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  const mk = (name) => new RestlessClient(`ws://127.0.0.1:${port}/restless`,
    { token: name, WebSocketImpl: WebSocket, reconnect: { initialDelayMs: 50, maxDelayMs: 200 } });
  const a = mk("alice"), b = mk("bob");
  let boardA, boardB;
  a.live("board", { room: "test" }, (d) => boardA = d);
  b.live("board", { room: "test" }, (d) => boardB = d);
  await Promise.all([a.connect(), b.connect()]);
  await waitFor(() => boardA && boardB);

  await a.call("task.create", { room: "test", title: "Sync me", assignee: "bob" });
  await waitFor(() => boardB.tasks.some((x) => x.title === "Sync me"));

  const env = await encryptNote("room-pw", "top secret plan");
  await a.call("note.add", { room: "test", envelope: env });
  await waitFor(() => boardB.notes.length === 1);
  assert.ok(!JSON.stringify(state.rooms.test).includes("top secret"),
    "server state must never contain plaintext");
  assert.equal(await decryptNote("room-pw", boardB.notes[0].envelope), "top secret plan");
  await assert.rejects(a.call("note.add", { room: "test", envelope: { plaintext: "nope" } }),
    /envelope/);

  // Offline: kill B, queue a write, heal, A sees it exactly once.
  b.disconnect(); await new Promise(r => setTimeout(r, 150));
  const queued = b.call("task.create", { room: "test", title: "Offline task" });
  assert.ok(b.outboxSize >= 1, "write queued while offline");
  await queued; // auto-reconnect flushes
  await waitFor(() => boardA.tasks.filter((x) => x.title === "Offline task").length === 1);
  a.close(); b.close();
});

test("REST baseline endpoints work", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  const board = await (await fetch(`http://127.0.0.1:${port}/api/board?room=lobby`)).json();
  assert.ok(Array.isArray(board.tasks));
  const res = await fetch(`http://127.0.0.1:${port}/api/action`, { method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ name: "task.create", args: { room: "lobby", title: "Via REST" } }) });
  assert.equal(res.status, 200);
});
