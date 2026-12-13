# PulseBoard encryption — how it works

Four layers, each doing a different job. No layer is magic; limits are
stated per layer. **Not audited.** Standard primitives only, no
home-grown cryptography.

## 1. Transport — TLS (`wss://`)
Restless runs over WebSocket. In production terminate TLS in front of
the server (reverse proxy / platform) and connect with `wss://`.
Encrypts everything on the wire against network observers. The server
still sees plaintext board data — that's what layer 4 is for. Local
demo uses plain `ws://` on localhost.

## 2. Auth + permissions
Handshake token → user; server authorizes per live query / action
(Restless `auth` + `authorize`). PulseBoard demo uses your display
name as token — **demo-grade, not real auth**. A real deployment
plugs in session/JWT verification in the same hook.

## 3. Edge integrity — HMAC
Restless Edge snapshots are HMAC-SHA256 signed, content-addressed
chunks: a CDN can serve them but cannot forge them; clients verify
before boot. Proves origin, not freshness.

## 4. E2E encrypted notes — PBKDF2 + AES-GCM
The notes channel is end-to-end encrypted in the browser
(`src/crypto.mjs`, WebCrypto; same code tested under Node):

```
passphrase ──PBKDF2-SHA256, 210,000 iterations, random 16B salt──▶ AES-GCM-256 key
note ──AES-GCM encrypt, random 12B IV──▶ envelope {v, salt, iv, ct} (base64)
envelope ──Restless action note.add──▶ server stores/relays ciphertext only
diffs to other browsers carry ciphertext; decrypt happens locally
```

- Server **cannot** read notes: it never receives the passphrase or
  key, and `note.add` refuses anything that isn't an envelope.
  Integration test asserts plaintext never appears in server state.
- Wrong passphrase or tampered ciphertext **fails visibly**: AES-GCM
  authentication tag verification throws; UI shows the failure.
- Same note encrypted twice differs (random salt + IV).

### What the server / network can still see (metadata)
Author name, room, timestamps, note count and ciphertext sizes,
board tasks/activity (not encrypted), connection timing/IP. E2E here
protects note **content**, not metadata.

### Key management limits (honest)
- Shared room passphrase: anyone with it reads all notes; no
  per-user keys, no forward secrecy, no rotation/revocation story.
- Lost passphrase = notes unrecoverable. Weak passphrase = offline
  brute-forceable at PBKDF2 cost (210k iterations slows, not stops).
- Passphrase typed in browser: XSS or a compromised client breaks
  everything, as with all web E2E.
- Production upgrade path: per-device keys (X25519 + sealed sender /
  MLS-style group keys) — deliberately out of scope for this pilot.

## Verify it yourself
`npm test` — roundtrip, wrong-key, tamper, uniqueness, and
server-never-sees-plaintext integration tests.
