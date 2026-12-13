// E2E encrypted notes: passphrase -> PBKDF2-SHA256 -> AES-GCM-256.
// Isomorphic: WebCrypto in browser, Node >=20 global crypto in tests.
// Server only ever sees the envelope {v, salt, iv, ct} (base64).
const enc = new TextEncoder(), dec = new TextDecoder();
const b64 = (buf) => btoa(String.fromCharCode(...new Uint8Array(buf)));
const unb64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
export const PBKDF2_ITERATIONS = 210000;

async function deriveKey(passphrase, salt) {
  const base = await crypto.subtle.importKey("raw", enc.encode(passphrase), "PBKDF2", false, ["deriveKey"]);
  return crypto.subtle.deriveKey(
    { name: "PBKDF2", salt, iterations: PBKDF2_ITERATIONS, hash: "SHA-256" },
    base, { name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
}

export async function encryptNote(passphrase, plaintext) {
  if (!passphrase) throw new Error("passphrase required");
  const salt = crypto.getRandomValues(new Uint8Array(16));
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const key = await deriveKey(passphrase, salt);
  const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, enc.encode(plaintext));
  return { v: 1, alg: "PBKDF2-SHA256+AES-GCM-256", salt: b64(salt), iv: b64(iv), ct: b64(ct) };
}

export async function decryptNote(passphrase, envelope) {
  const key = await deriveKey(passphrase, unb64(envelope.salt));
  // Throws on wrong passphrase or tampered ciphertext (GCM tag).
  const pt = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv: unb64(envelope.iv) }, key, unb64(envelope.ct));
  return dec.decode(pt);
}

export function isEnvelope(x) {
  return !!x && x.v === 1 && typeof x.salt === "string" &&
    typeof x.iv === "string" && typeof x.ct === "string" &&
    x.salt.length <= 64 && x.iv.length <= 64 && x.ct.length <= 20000;
}
