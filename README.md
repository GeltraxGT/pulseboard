# ⚡ PulseBoard

Live team board built on the [Restless Protocol](https://github.com/GeltraxGT/restless) by GeltraxGT —
no REST, no cache, no polling. Rooms, tasks (create/move/assign),
presence + activity feed, a **payload inspector** showing every frame's
type/seq/bytes live, offline queue with kill/heal connection, and
**E2E encrypted notes** the server cannot read.

![PulseBoard](docs/screenshots/demo.png)
![Kill/heal](docs/screenshots/pulseboard.gif)

## Run it (two browsers = live sync)

```bash
git clone https://github.com/GeltraxGT/pulseboard
cd pulseboard && npm install && npm start
# http://localhost:4732 — open in two browsers, move a task in one
```

Restless is publish-ready but not on npm yet (owner publish step:
[restless#29](https://github.com/GeltraxGT/restless/issues/29)), so its
built packages are vendored in `vendor/restless/` (from restless
`a9ae4c0`, MIT, see that folder's README) — stated honestly, no fake
registry dependency. Refresh with `npm run refresh-vendor`; options and
the post-publish switch are in [docs/DEPENDENCIES.md](docs/DEPENDENCIES.md).

## How it works

```
Browser A ─┐  live("board",{room}) subscribe ──▶ snapshot, then diffs only
Browser B ─┤  call("task.move",{...}) action ──▶ server state ──▶ diff to all
           │  offline? action queues in outbox, flushes on reconnect (idempotent)
Server: one WebSocket per client, sequence numbers, resume replays missed diffs
Notes:  browser encrypts (PBKDF2+AES-GCM) ──▶ server relays ciphertext ──▶ browsers decrypt
```

Frontend code is `client.live(...)` + `client.call(...)` — no fetch,
no cache invalidation, no polling loop. REST endpoints
(`/api/board`, `/api/action`) exist only as the benchmark baseline and
curl debugging path.

## Payload & efficiency (measured, `npm run bench`)

100-task board (18,074 B snapshot), 5 readers, loopback —
`bench/results.json`:

| | Restless | REST polling 500 ms |
|---|---:|---:|
| Bytes / mutation / reader | **1,207 B** | 5,890 B |
| Median update latency | 15 ms | 18 ms |
| Idle bytes, 3 s, 5 readers | **0 B** | 506,072 B |
| Reconnect after 5 missed | 15 ms replay | full refetch |

Honest reading: diffs here are ~1.2 KB because every mutation also
updates the activity feed — bigger than Restless's 145 B/mutation on
its own bench. Polling latency looks close on loopback because polls
are frequent; its structural cost is idle burn (half a megabyte in
3 s doing nothing) and staleness on real networks — Restless 2G
update 180 ms vs polling 3,563 ms in the
[restless low-internet bench](https://github.com/GeltraxGT/restless/blob/main/bench/lownet-results.json).
Payload inspector in the app shows real frames: a task move diff is
a few hundred bytes vs an 18 KB board.

## Advantages

- Live by default: every browser current, no refresh, no polling
- Offline writes queue and sync exactly once (idempotency keys)
- Reconnect replays missed diffs, not the whole board
- Zero idle bandwidth; small diffs suit low-internet links
- E2E notes: server compromise doesn't leak note content
- Inspector makes the wire visible — debugging by looking

## Disadvantages — fixed, and what remains

Fixed since the first pilot (each with a test or a bench):

- ✅ **CDN-cacheable public board.** The public projection (no presence,
  no note envelopes) is served as a Restless Edge snapshot with
  br/gzip negotiation: **1,431 B brotli** (1,798 B gzip) for a 100-task
  lobby board, and a cached revalidate is **304 / 0 B**; immutable
  `/edge/<hash>` chunks skip the origin. The interactive socket itself
  is still not cacheable — that half is per-viewer by nature.
  `npm run bench:cdn`, numbers in
  [bench/cdn-results.json](bench/cdn-results.json).
- ✅ **Cold start.** HTTP bootstrap races the socket, service worker
  caches shell + last snapshot, skeleton first paint: first visible
  board on 2G **14,198 → 4,956 ms** (3G 2,559 → 994 ms), wire
  74,905 → 24,602 B. See [Cold start](#cold-start) below.
- ✅ **Persistence across restart.** Write-through on every mutation —
  SQLite (`node:sqlite`, Node ≥ 22.13) or atomic JSON with `.bak`
  fallback (Node 20) — with kill-9 restart-recovery tests for both
  backends, corrupt-store quarantine, and backup/restore. See
  [Persistence](#persistence) below.
- ✅ **npm-ready, vendored refresh automated.** Restless packages are
  renamed `@geltraxgt/restless-*` and publish-ready (release workflow +
  `RELEASING.md` in that repo); until the owner publish step
  ([restless#29](https://github.com/GeltraxGT/restless/issues/29))
  lands, PulseBoard vendors the build (currently restless `a9ae4c0`)
  and refreshes it with one command, `npm run refresh-vendor`
  (dry-run preview, source commit re-stamped). See
  [docs/DEPENDENCIES.md](docs/DEPENDENCIES.md).

Still true, stated plainly:

- Stateful socket is harder to curl than REST (debug CLI/endpoints help)
- Single-process in this pilot: durable on disk, but multi-node still
  needs Restless stores + a shared DB
- Shared-passphrase E2E: no forward secrecy/per-user keys (see
  [ENCRYPTION.md](ENCRYPTION.md))
- Restless is v1 and not npm-published yet — the publish step above is
  the owner's, not done until the packages are actually on the registry

## Persistence

`npm start` persists board/tasks/rooms/activity and note ciphertext
(never plaintext; presence is ephemeral) write-through on every
mutation: SQLite via `node:sqlite` on Node ≥ 22.13, atomic JSON file
(temp + fsync + rename, `.bak` fallback) on Node 20. Data dir:
`PULSEBOARD_DATA_DIR` (default `./data`); backend override:
`PULSEBOARD_STORE=auto|sqlite|json|memory`. Corrupt store files are
quarantined (`*.corrupt-<ts>`), never silently wiped.

```bash
npm run backup -- backup.json    # export JSON (notes stay ciphertext)
npm run restore -- backup.json   # import (stop the server first)
npm run bench:persist            # write-latency overhead vs in-memory
```

## Encryption

Layers: `wss://` TLS transport, auth/permissions, HMAC-signed Edge
snapshots, and E2E notes via PBKDF2-SHA256 (210k) → AES-GCM-256 in
the browser. Full design, metadata exposure and limits:
[ENCRYPTION.md](ENCRYPTION.md). Not audited.

## Tests

```bash
npm test   # 28 tests: crypto roundtrip/wrong-key/tamper, two-client
           # sync, offline flush, server-never-sees-plaintext, REST
           # baseline, persistence/restart, CDN headers, cold-start SW
```

CI: Node 20 + 22. Pages site explains the app; the live board needs
the server (`npm start`).

## Cold start

HTTP bootstrap snapshot races the WS connect; a service worker caches
the shell + last snapshot (stale-while-revalidate, offline shell);
modulepreload hints + loading skeleton, so first paint is never blank.
First visible board (30 tasks, userspace-shaped links, median):
2G 14,198 → 4,956 ms, 3G 2,559 → 994 ms; wire 74,905 → 24,602 B.
Repeat visits seed from the cached snapshot. `npm run bench:coldstart`,
numbers in `bench/coldstart-results.json` (limits stated there/in-file).
