import test from "node:test";
import assert from "node:assert";
import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { fromDocument, loadSqlite, openStore, toDocument } from "../src/store.mjs";
import { encryptNote, decryptNote } from "../src/crypto.mjs";

const root = fileURLToPath(new URL("..", import.meta.url));
const tmp = (t) => {
  const dir = mkdtempSync(join(tmpdir(), "pulseboard-persist-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
};
const sampleState = () => ({ rooms: { ops: {
  name: "ops",
  tasks: [{ id: "t-1", title: "Persist me", column: "doing", assignee: "alice" }],
  activity: [{ id: "a-1", text: "alice created “Persist me”", ts: 1 }],
  notes: [{ id: "n-1", author: "alice", ts: 2,
    envelope: { v: 1, salt: "c2FsdA==", iv: "aXY=", ct: "Y2lwaGVy" } }],
  presence: { alice: 123 },
} } });

test("json store roundtrip: presence stripped, seq + ciphertext kept", (t) => {
  const dir = tmp(t);
  const store = openStore({ dataDir: dir, kind: "json", log: () => {} });
  assert.equal(store.load(), null, "first run has nothing to load");
  store.save(toDocument(sampleState(), 41));
  const loaded = openStore({ dataDir: dir, kind: "json", log: () => {} }).load();
  assert.equal(loaded.seq, 41);
  assert.equal(loaded.rooms.ops.tasks[0].title, "Persist me");
  assert.equal(loaded.rooms.ops.notes[0].envelope.ct, "Y2lwaGVy");
  assert.deepEqual(loaded.rooms.ops.presence, {}, "presence is ephemeral");
  assert.ok(!readFileSync(join(dir, "state.json"), "utf8").includes("alice\":123"));
});

test("sqlite store roundtrip (skipped where node:sqlite is absent)", (t) => {
  if (!loadSqlite()) return t.skip(`node:sqlite unavailable on ${process.version}`);
  const dir = tmp(t);
  const store = openStore({ dataDir: dir, kind: "sqlite", log: () => {} });
  assert.equal(store.load(), null);
  store.save(toDocument(sampleState(), 7));
  store.close();
  const reopened = openStore({ dataDir: dir, kind: "sqlite", log: () => {} });
  const loaded = reopened.load();
  assert.equal(loaded.seq, 7);
  assert.equal(loaded.rooms.ops.tasks.length, 1);
  assert.deepEqual(loaded.rooms.ops.presence, {});
  reopened.close();
});

test("auto backend: sqlite where available, json otherwise; existing format wins", (t) => {
  const dir = tmp(t);
  const auto = openStore({ dataDir: dir, kind: "auto", log: () => {} });
  assert.equal(auto.backend, loadSqlite() ? "sqlite" : "json");
  auto.close();
  // A pre-existing JSON store is honoured even on sqlite-capable Node,
  // so switching Node versions never orphans the data.
  const dir2 = tmp(t);
  openStore({ dataDir: dir2, kind: "json", log: () => {} }).save(toDocument(sampleState(), 1));
  assert.equal(openStore({ dataDir: dir2, kind: "auto", log: () => {} }).backend, "json");
});

test("corrupt json: falls back to .bak, quarantines the bad file", (t) => {
  const dir = tmp(t);
  const store = openStore({ dataDir: dir, kind: "json", log: () => {} });
  store.save(toDocument(sampleState(), 1));       // becomes .bak
  const newer = sampleState();
  newer.rooms.ops.tasks[0].title = "Newer";
  store.save(toDocument(newer, 2));               // main
  writeFileSync(join(dir, "state.json"), "{ torn write");
  const logs = [];
  const loaded = openStore({ dataDir: dir, kind: "json", log: (m) => logs.push(m) }).load();
  assert.equal(loaded.seq, 1, "recovered the .bak document");
  assert.equal(loaded.rooms.ops.tasks[0].title, "Persist me");
  assert.ok(readdirSync(dir).some((f) => f.startsWith("state.json.corrupt-")),
    "corrupt file quarantined, not deleted");
  assert.ok(logs.some((m) => m.includes("quarantined")), "recovery is logged loudly");
});

test("corrupt json with no usable backup: seeds fresh, quarantines, no crash", (t) => {
  const dir = tmp(t);
  writeFileSync(join(dir, "state.json"), "not json at all");
  writeFileSync(join(dir, "state.json.bak"), "also not json");
  const loaded = openStore({ dataDir: dir, kind: "json", log: () => {} }).load();
  assert.equal(loaded, null, "caller seeds instead of crash-looping");
  assert.equal(readdirSync(dir).filter((f) => f.includes(".corrupt-")).length, 2);
});

test("corrupt sqlite file: quarantined and re-created, no crash-loop", (t) => {
  if (!loadSqlite()) return t.skip(`node:sqlite unavailable on ${process.version}`);
  const dir = tmp(t);
  writeFileSync(join(dir, "state.db"), "this is not a sqlite database");
  const store = openStore({ dataDir: dir, kind: "sqlite", log: () => {} });
  assert.equal(store.load(), null);
  store.save(toDocument(sampleState(), 3));
  assert.equal(store.load().seq, 3);
  store.close();
  assert.ok(readdirSync(dir).some((f) => f.startsWith("state.db.corrupt-")));
});

test("migration: v0 bare {rooms} loads; future version refused", () => {
  const v0 = { rooms: sampleState().rooms };
  const loaded = fromDocument(v0);
  assert.equal(loaded.rooms.ops.tasks[0].title, "Persist me");
  assert.deepEqual(loaded.rooms.ops.presence, {});
  assert.throws(() => fromDocument({ version: 99, rooms: {} }), /newer than supported/);
  assert.throws(() => fromDocument({ version: 1, rooms: { x: {
    tasks: [], activity: [], notes: [{ envelope: { plaintext: "nope" } }] } } }),
    /E2E envelope/, "plaintext notes are refused at the store boundary too");
});

// --- Restart recovery through the real server process ---

async function startServer(t, dataDir, extraEnv = {}) {
  const child = spawn(process.execPath, [join(root, "src/server.mjs")], {
    env: { ...process.env, PORT: "0", PULSEBOARD_DATA_DIR: dataDir, ...extraEnv },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => { try { child.kill("SIGKILL"); } catch {} });
  let out = "";
  const port = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`server start timeout: ${out}`)), 10000);
    child.stdout.on("data", (c) => {
      out += c;
      const m = out.match(/localhost:(\d+)/);
      if (m) { clearTimeout(timer); resolve(Number(m[1])); }
    });
    child.stderr.on("data", (c) => { out += c; });
    child.on("exit", (code) => { clearTimeout(timer); reject(new Error(`server exited ${code}: ${out}`)); });
  });
  return { child, port, output: () => out };
}
const act = async (port, name, args, user = "alice") => {
  const res = await fetch(`http://127.0.0.1:${port}/api/action`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ name, args, user }) });
  assert.equal(res.status, 200, await res.clone().text().catch(() => ""));
  return (await res.json()).result;
};
const board = async (port, roomName) =>
  (await fetch(`http://127.0.0.1:${port}/api/board?room=${roomName}`)).json();
const waitExit = (child) => new Promise((r) => child.on("exit", r));

for (const kind of ["auto", "json"]) {
  test(`restart recovery (store=${kind}): kill -9, state intact, ciphertext only`, async (t) => {
    const dir = tmp(t);
    const env = kind === "auto" ? {} : { PULSEBOARD_STORE: kind };
    const secret = "restart-secret-plaintext";
    const envelope = await encryptNote("room-pw", secret);

    const first = await startServer(t, dir, env);
    const task = await act(first.port, "task.create",
      { room: "ops", title: "Survive restart", assignee: "bob" });
    await act(first.port, "task.move", { room: "ops", id: task.id, column: "doing" });
    await act(first.port, "note.add", { room: "ops", envelope });
    await act(first.port, "presence.join", { room: "ops" });
    const before = await board(first.port, "ops");
    assert.deepEqual(Object.keys(before.presence), ["alice"]);

    first.child.kill("SIGKILL"); // no graceful shutdown: fsync/WAL or nothing
    await waitExit(first.child);

    // Nothing on disk may contain the note plaintext.
    for (const f of readdirSync(dir)) {
      const bytes = readFileSync(join(dir, f));
      assert.ok(!bytes.includes(secret), `${f} must not contain note plaintext`);
    }

    const second = await startServer(t, dir, env);
    const after = await board(second.port, "ops");
    assert.equal(after.tasks.length, 1);
    assert.equal(after.tasks[0].id, task.id);
    assert.equal(after.tasks[0].column, "doing");
    assert.equal(after.tasks[0].assignee, "bob");
    assert.ok(after.activity.some((a) => a.text.includes("Survive restart")));
    assert.equal(after.notes.length, 1);
    assert.deepEqual(after.notes[0].envelope, envelope);
    assert.equal(await decryptNote("room-pw", after.notes[0].envelope), secret);
    assert.deepEqual(after.presence, {}, "presence does not survive restart");
    // Lobby seed + room list survived too, ids keep advancing.
    assert.ok((await board(second.port, "lobby")).tasks.length >= 3);
    const next = await act(second.port, "task.create", { room: "ops", title: "After restart" });
    assert.notEqual(next.id, task.id);
    second.child.kill("SIGTERM");
    await waitExit(second.child);
  });
}

test("backup export -> wipe -> restore roundtrip; bad import refused", async (t) => {
  const dir = tmp(t);
  const cli = (args, env = {}) => spawnSync(process.execPath,
    [join(root, "src/backup.mjs"), ...args],
    { env: { ...process.env, PULSEBOARD_DATA_DIR: dir, PULSEBOARD_STORE: "json", ...env },
      encoding: "utf8" });

  const server = await startServer(t, dir, { PULSEBOARD_STORE: "json" });
  await act(server.port, "task.create", { room: "ops", title: "Back me up" });
  server.child.kill("SIGTERM");
  await waitExit(server.child);

  const backupFile = join(dir, "backup.json");
  let res = cli(["export", backupFile]);
  assert.equal(res.status, 0, res.stderr);
  const doc = JSON.parse(readFileSync(backupFile, "utf8"));
  assert.equal(doc.rooms.ops.tasks[0].title, "Back me up");

  // Wipe the store, restore from the export, board is back.
  rmSync(join(dir, "state.json")); rmSync(join(dir, "state.json.bak"), { force: true });
  res = cli(["import", backupFile]);
  assert.equal(res.status, 0, res.stderr);
  assert.ok(existsSync(join(dir, "state.json")));
  const restored = await startServer(t, dir, { PULSEBOARD_STORE: "json" });
  assert.equal((await board(restored.port, "ops")).tasks[0].title, "Back me up");
  restored.child.kill("SIGTERM");
  await waitExit(restored.child);

  // Invalid import: nonzero exit, existing state untouched.
  const bad = join(dir, "bad.json");
  writeFileSync(bad, JSON.stringify({ version: 1, rooms: { x: {
    tasks: [], activity: [], notes: [{ envelope: { plaintext: "no" } }] } } }));
  res = cli(["import", bad]);
  assert.notEqual(res.status, 0);
  assert.match(res.stderr, /refusing to import/);
  const check = openStore({ dataDir: dir, kind: "json", log: () => {} }).load();
  assert.equal(check.rooms.ops.tasks[0].title, "Back me up");
});
