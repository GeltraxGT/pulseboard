// Issue #4: public board read-only via Edge auto-publish — cache
// headers/ETag 304, br/gzip, public projection, client boot + catchup.
import test from "node:test"; import assert from "node:assert";
import { request } from "node:http";
import { brotliDecompressSync, gunzipSync } from "node:zlib";
import WebSocket from "ws";
import { RestlessClient } from "../vendor/restless/client.js";
import { createPulseBoard, applyAction } from "../src/server.mjs";
import { encryptNote } from "../src/crypto.mjs";

const waitFor = async (fn, ms = 4000) => { const t = Date.now();
  while (!fn()) { if (Date.now() - t > ms) throw new Error("timeout"); await new Promise(r => setTimeout(r, 25)); } };

function rawGet(port, path, headers = {}) {
  return new Promise((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port, path, headers }, (res) => {
      const chunks = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
    });
    req.on("error", reject); req.end();
  });
}
const latestPath = (room) =>
  `/edge/latest/board?args=${encodeURIComponent(JSON.stringify({ room }))}`;

async function seedLobby(app) {
  for (let i = 0; i < 30; i++)
    applyAction("task.create", { room: "lobby", title: `Public task ${i} with a realistic title`, assignee: "team" }, "seed");
  applyAction("presence.join", { room: "lobby" }, "alice");
  const envelope = await encryptNote("room-pw", "top secret plan");
  applyAction("note.add", { room: "lobby", envelope }, "alice");
  await app.restless.publish();
}

test("public lobby snapshot: cache headers, br/gzip, ETag 304, projection only", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  await seedLobby(app);

  const identity = await rawGet(port, latestPath("lobby"));
  assert.equal(identity.status, 200);
  assert.equal(identity.headers["cache-control"], "public, max-age=0, stale-while-revalidate=30");
  assert.equal(identity.headers.vary, "Accept-Encoding");
  assert.match(identity.headers.etag, /^"[a-f0-9]{64}"$/);
  assert.match(identity.headers["content-location"], /^\/edge\/[a-f0-9]{64}$/);
  const signed = JSON.parse(identity.body.toString());
  assert.equal(app.edge.verify(signed), true, "snapshot chunk signature verifies");
  assert.equal(typeof signed.chunk.seq, "number");

  // Public projection: tasks/activity yes; presence, note envelopes and
  // join activity never leave the room.
  const data = signed.chunk.data;
  assert.equal(data.public, true);
  assert.ok(data.tasks.length >= 30);
  assert.deepEqual(data.presence, {});
  assert.deepEqual(data.notes, []);
  assert.ok(!identity.body.toString().includes("alice joined"));
  assert.ok(!identity.body.toString().includes("top secret"));

  for (const [ae, enc, decode] of [["gzip", "gzip", gunzipSync], ["gzip, deflate, br", "br", brotliDecompressSync]]) {
    const res = await rawGet(port, latestPath("lobby"), { "accept-encoding": ae });
    assert.equal(res.headers["content-encoding"], enc);
    assert.equal(res.headers.etag, `"${signed.hash}-${enc}"`, "per-encoding ETag");
    assert.ok(res.body.length < identity.body.length / 3, `${enc} ${res.body.length}B << identity ${identity.body.length}B`);
    assert.deepEqual(decode(res.body), identity.body);
    // Cached revalidation: 304, zero body.
    const revalidated = await rawGet(port, latestPath("lobby"),
      { "accept-encoding": ae, "if-none-match": res.headers.etag });
    assert.equal(revalidated.status, 304);
    assert.equal(revalidated.body.length, 0);
    assert.equal(revalidated.headers.etag, res.headers.etag);
  }
  // Identity validator presented by a br client: fresh 200, not a 304.
  const crossed = await rawGet(port, latestPath("lobby"),
    { "accept-encoding": "br", "if-none-match": identity.headers.etag });
  assert.equal(crossed.status, 200);

  // Immutable chunk URL: year-long cache, same validators.
  const immutable = await rawGet(port, identity.headers["content-location"], { "accept-encoding": "br" });
  assert.equal(immutable.status, 200);
  assert.equal(immutable.headers["cache-control"], "public, max-age=31536000, stale-while-revalidate=86400");
  const immutable304 = await rawGet(port, identity.headers["content-location"],
    { "accept-encoding": "br", "if-none-match": immutable.headers.etag });
  assert.equal(immutable304.status, 304);
});

test("non-public rooms are never edge-published", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  applyAction("task.create", { room: "secret-room", title: "Private task" }, "alice");
  // Even an explicit publish for that variant must be refused by the
  // anonymous-authorize gate.
  await app.restless.publish("board", { room: "secret-room" });
  assert.equal(app.restless.edgeSnapshot("board", { room: "secret-room" }), undefined);
  const res = await rawGet(port, latestPath("secret-room"));
  assert.equal(res.status, 404);
  assert.equal(res.headers["cache-control"], "no-store");
  assert.ok(!res.body.toString().includes("Private task"));
});

test("client boots from Edge snapshot, then diff-catch-up to full board", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  await seedLobby(app);

  const renders = [];
  const viewer = new RestlessClient(`ws://127.0.0.1:${port}/restless`, {
    token: "viewer", WebSocketImpl: WebSocket,
    edgeBoot: { snapshotUrl: `http://127.0.0.1:${port}/edge/latest/{query}?args={args}` },
  });
  viewer.live("board", { room: "lobby" }, (d) => renders.push(structuredClone(d)));
  await viewer.connect();
  await waitFor(() => renders.length >= 1);
  // First render is the CDN projection (booted before socket snapshot).
  assert.equal(renders[0].public, true, "first render came from the Edge snapshot");
  assert.deepEqual(renders[0].notes, []);
  // Catch-up diff upgrades to the full board: notes + presence appear,
  // the public marker is diffed away.
  await waitFor(() => renders.at(-1).notes.length >= 1);
  assert.equal(renders.at(-1).public, undefined);
  assert.ok(renders.at(-1).presence.alice, "presence arrives via catch-up diff");

  // Live mutations still flow over the socket after boot.
  const writer = new RestlessClient(`ws://127.0.0.1:${port}/restless`,
    { token: "bob", WebSocketImpl: WebSocket });
  await writer.connect();
  await writer.call("task.create", { room: "lobby", title: "After boot" });
  await waitFor(() => renders.at(-1).tasks.some((x) => x.title === "After boot"));
  // And the edge snapshot moved too (auto-publish on change).
  const latest = await rawGet(port, latestPath("lobby"));
  assert.ok(latest.body.toString().includes("After boot"), "edge latest tracks mutations");
  viewer.close(); writer.close();
});

test("static shell revalidates with ETag 304", async (t) => {
  const app = createPulseBoard(); const port = await app.listen(0);
  t.after(() => app.close());
  const first = await rawGet(port, "/vendor/restless/client.js");
  assert.equal(first.status, 200);
  assert.match(first.headers.etag, /^"[a-f0-9]{64}"$/);
  assert.match(first.headers["cache-control"], /stale-while-revalidate/);
  const revalidated = await rawGet(port, "/vendor/restless/client.js",
    { "if-none-match": first.headers.etag });
  assert.equal(revalidated.status, 304);
  assert.equal(revalidated.body.length, 0);
});
