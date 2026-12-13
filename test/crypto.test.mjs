import test from "node:test"; import assert from "node:assert";
import { encryptNote, decryptNote, isEnvelope } from "../src/crypto.mjs";

test("E2E roundtrip", async () => {
  const env = await encryptNote("correct horse", "launch codes are cake");
  assert.ok(isEnvelope(env)); assert.ok(!JSON.stringify(env).includes("launch"));
  assert.equal(await decryptNote("correct horse", env), "launch codes are cake");
});
test("wrong passphrase fails", async () => {
  const env = await encryptNote("right", "secret");
  await assert.rejects(decryptNote("wrong", env));
});
test("tampered ciphertext fails (GCM tag)", async () => {
  const env = await encryptNote("pw", "secret");
  const bad = { ...env, ct: (env.ct[0] === "A" ? "B" : "A") + env.ct.slice(1) };
  await assert.rejects(decryptNote("pw", bad));
});
test("same plaintext encrypts differently (random salt+iv)", async () => {
  const a = await encryptNote("pw", "x"), b = await encryptNote("pw", "x");
  assert.notEqual(a.ct, b.ct); assert.notEqual(a.salt, b.salt);
});
