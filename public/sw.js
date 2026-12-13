// PulseBoard service worker — cold start (issue #3).
// Versioned caches: bump VERSION to invalidate every cached shell and
// snapshot on deploy (old caches are deleted on activate).
//  - App shell: stale-while-revalidate; offline navigation falls back
//    to the cached shell, so a repeat visit never shows a blank page
//    or a browser error.
//  - Last board snapshot: the bootstrap POST response is stored under a
//    synthetic GET key per room; app.js seeds its first render from it
//    (marked stale) and live Restless data reconciles over it. If the
//    bootstrap fetch fails (offline), the cached snapshot is served.
//  - Mutations and the WebSocket are never intercepted: non-GET
//    requests other than bootstrap pass straight through.
// The snapshot contains tasks/activity plus E2E note *ciphertext* only
// (same trust level as the persisted offline outbox in localStorage).
const VERSION = "v1";
const SHELL_CACHE = `pulseboard-shell-${VERSION}`;
const SNAPSHOT_CACHE = `pulseboard-snapshot-${VERSION}`;
const SHELL = ["/", "/style.css", "/app.js", "/vendor/restless/client.js",
  "/vendor/restless/protocol.js", "/src/crypto.mjs"];
// Keep in sync with SNAPSHOT_KEY in app.js.
const snapshotKey = (room) => `/__snapshot/board?room=${encodeURIComponent(room || "lobby")}`;

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches.open(SHELL_CACHE).then((cache) => cache.addAll(SHELL))
      .then(() => self.skipWaiting()));
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys
        .filter((k) => k !== SHELL_CACHE && k !== SNAPSHOT_CACHE)
        .map((k) => caches.delete(k))))
      .then(() => self.clients.claim()));
});

async function staleWhileRevalidate(request, cacheName) {
  const cache = await caches.open(cacheName);
  const cached = await cache.match(request);
  const network = fetch(request).then((response) => {
    if (response.ok) cache.put(request, response.clone());
    return response;
  });
  if (cached) {
    network.catch(() => {}); // revalidation failure keeps the stale copy
    return cached;
  }
  return network;
}

async function handleBootstrap(request) {
  // Room comes from the subscription args; clone before consuming.
  let room = "lobby";
  try {
    const body = await request.clone().json();
    room = body?.subscriptions?.[0]?.args?.room || room;
  } catch { /* malformed body: server will reject it */ }
  const key = snapshotKey(room);
  try {
    const response = await fetch(request);
    if (response.ok) {
      const cache = await caches.open(SNAPSHOT_CACHE);
      await cache.put(key, response.clone());
    }
    return response;
  } catch (err) {
    // Offline: serve the last snapshot stale; app marks it as such and
    // the socket reconciles when it reconnects.
    const cache = await caches.open(SNAPSHOT_CACHE);
    const cached = await cache.match(key);
    if (cached) return cached;
    throw err;
  }
}

self.addEventListener("fetch", (event) => {
  const { request } = event;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (request.method === "POST" && url.pathname === "/restless/bootstrap") {
    event.respondWith(handleBootstrap(request));
    return;
  }
  if (request.method !== "GET") return; // mutations: never cached
  if (url.pathname.startsWith("/api/") || url.pathname === "/healthz") return;
  if (request.mode === "navigate") {
    event.respondWith(staleWhileRevalidate(request, SHELL_CACHE)
      .catch(async () => {
        const cache = await caches.open(SHELL_CACHE);
        return (await cache.match("/")) || Response.error();
      }));
    return;
  }
  if (SHELL.includes(url.pathname)) {
    event.respondWith(staleWhileRevalidate(request, SHELL_CACHE));
  }
});
