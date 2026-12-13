// Service-worker logic tests (issue #3): load the real public/sw.js in
// a vm with mocked self/caches/fetch and dispatch install/activate/
// fetch events. No browser needed; Cache Storage semantics that matter
// here (match/put/addAll/keys/delete) are modelled faithfully.
import test from "node:test"; import assert from "node:assert";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const ORIGIN = "http://localhost:4732";
const keyOf = (req) => typeof req === "string"
  ? new URL(req, ORIGIN).href : req.url;

function makeEnv(fetchImpl) {
  const stores = new Map(); // cacheName -> Map(url -> Response)
  const listeners = {};
  const caches = {
    async open(name) {
      if (!stores.has(name)) stores.set(name, new Map());
      const store = stores.get(name);
      return {
        async match(req) { const r = store.get(keyOf(req)); return r?.clone(); },
        async put(req, res) { store.set(keyOf(req), res.clone()); },
        async addAll(urls) {
          for (const u of urls) {
            const res = await fetchImpl(new Request(new URL(u, ORIGIN)));
            if (!res.ok) throw new Error(`addAll ${u} ${res.status}`);
            store.set(keyOf(u), res.clone());
          }
        },
      };
    },
    async keys() { return [...stores.keys()]; },
    async delete(name) { return stores.delete(name); },
  };
  const self = {
    location: { origin: ORIGIN },
    addEventListener: (type, fn) => { listeners[type] = fn; },
    skipWaiting: async () => { self.skipped = true; },
    clients: { claim: async () => { self.claimed = true; } },
  };
  const sandbox = { self, caches, fetch: fetchImpl, URL, Response, Request, console };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(readFileSync(new URL("../public/sw.js", import.meta.url), "utf8"), sandbox);
  const dispatch = async (type, event = {}) => {
    let waited, responded;
    listeners[type]({ waitUntil: (p) => { waited = p; },
      respondWith: (p) => { responded = p; }, ...event });
    if (waited) await waited;
    return responded ? await responded : undefined;
  };
  return { stores, self, dispatch };
}
const okFetch = async (req) => new Response(`body:${new URL(req.url).pathname}`,
  { status: 200, headers: { "content-type": "text/plain" } });

test("install precaches the versioned shell; activate drops old caches", async () => {
  const env = makeEnv(okFetch);
  env.stores.set("pulseboard-shell-v0", new Map());
  env.stores.set("unrelated", new Map());
  await env.dispatch("install");
  assert.equal(env.self.skipped, true);
  const shell = env.stores.get("pulseboard-shell-v1");
  assert.ok(shell, "versioned shell cache exists");
  for (const p of ["/", "/style.css", "/app.js", "/vendor/restless/client.js",
    "/vendor/restless/protocol.js", "/src/crypto.mjs"])
    assert.ok(shell.has(new URL(p, ORIGIN).href), `precached ${p}`);
  await env.dispatch("activate");
  assert.equal(env.self.claimed, true);
  assert.deepEqual([...env.stores.keys()], ["pulseboard-shell-v1"],
    "old-version and unrelated caches deleted");
});

test("offline navigation serves the cached shell", async () => {
  let online = true;
  const env = makeEnv(async (req) => {
    if (!online) throw new TypeError("offline");
    return okFetch(req);
  });
  await env.dispatch("install");
  online = false;
  // Node's Request rejects mode:"navigate"; a request-like object is
  // enough for the fields sw.js reads (url/method/mode).
  const res = await env.dispatch("fetch", { request:
    { url: ORIGIN + "/", method: "GET", mode: "navigate" } });
  assert.equal(await res.text(), "body:/");
});

test("shell assets are stale-while-revalidate", async () => {
  let version = 1;
  const env = makeEnv(async () => new Response(`app-v${version}`, { status: 200 }));
  await env.dispatch("install"); // caches app-v1
  version = 2;
  const req = () => new Request(ORIGIN + "/app.js");
  const first = await env.dispatch("fetch", { request: req() });
  assert.equal(await first.text(), "app-v1", "stale copy served immediately");
  await new Promise((r) => setTimeout(r, 20)); // background revalidation
  const second = await env.dispatch("fetch", { request: req() });
  assert.equal(await second.text(), "app-v2", "cache refreshed in background");
});

test("bootstrap snapshot is cached per room and served offline; mutations pass through", async () => {
  let online = true;
  const snapshot = JSON.stringify({ type: "bootstrap",
    snapshots: [{ query: "board", data: { tasks: [{ id: "t-1" }] } }] });
  const env = makeEnv(async (req) => {
    if (!online) throw new TypeError("offline");
    if (new URL(req.url).pathname === "/restless/bootstrap")
      return new Response(snapshot, { status: 200,
        headers: { "content-type": "application/json" } });
    return okFetch(req);
  });
  const bootstrapReq = () => new Request(ORIGIN + "/restless/bootstrap", {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ subscriptions: [{ id: "s1", query: "board", args: { room: "lobby" } }] }) });
  const live = await env.dispatch("fetch", { request: bootstrapReq() });
  assert.equal(await live.text(), snapshot);
  const snapCache = env.stores.get("pulseboard-snapshot-v1");
  assert.ok(snapCache?.has(`${ORIGIN}/__snapshot/board?room=lobby`),
    "snapshot stored under the synthetic per-room key app.js reads");

  online = false;
  const stale = await env.dispatch("fetch", { request: bootstrapReq() });
  assert.equal(await stale.text(), snapshot, "offline bootstrap serves last snapshot");

  // Non-bootstrap mutations are never intercepted.
  let intercepted = false;
  const env2 = makeEnv(okFetch);
  await env2.dispatch("fetch", { request: new Request(ORIGIN + "/api/action",
    { method: "POST", body: "{}" }),
    respondWith: () => { intercepted = true; } });
  assert.equal(intercepted, false);
});
