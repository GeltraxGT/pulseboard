#!/usr/bin/env node
// Backup / restore CLI for PulseBoard persisted state.
//
//   npm run backup  -- [outfile]     export JSON (default: stdout)
//   npm run restore -- <infile>      import JSON into the data dir
//   node src/backup.mjs export|import ...
//
// Data dir / backend come from PULSEBOARD_DATA_DIR / PULSEBOARD_STORE,
// same as the server. Export is the portable document
// { version, savedAt, seq, rooms } — notes stay E2E ciphertext.
// Stop the server before restore: a running server holds state in
// memory and would overwrite the restored file on its next write.
// Restore first copies any existing store file to
// pre-restore-<timestamp>-<file> in the data dir.
import { readFileSync, writeFileSync } from "node:fs";
import { fromDocument, openStore, resolveDataDir, snapshotExisting } from "./store.mjs";

const [cmd, arg] = process.argv.slice(2);
const dataDir = resolveDataDir();
const kind = process.env.PULSEBOARD_STORE ?? "auto";

function fail(msg) {
  console.error(`[pulseboard] ${msg}`);
  process.exit(1);
}

if (cmd === "export" || cmd === "backup") {
  const store = openStore({ dataDir, kind });
  if (!store) fail("PULSEBOARD_STORE=memory has nothing to back up");
  const doc = store.readDocument();
  store.close();
  if (!doc) fail(`no persisted state found in ${dataDir} (has the server run yet?)`);
  const text = JSON.stringify(doc, null, 2) + "\n";
  if (arg && arg !== "-") {
    writeFileSync(arg, text);
    console.error(`[pulseboard] exported ${Object.keys(doc.rooms).length} room(s) ` +
      `from ${store.backend} store to ${arg}`);
  } else process.stdout.write(text);
} else if (cmd === "import" || cmd === "restore") {
  if (!arg) fail("usage: npm run restore -- <backup.json>");
  let doc;
  try {
    doc = JSON.parse(readFileSync(arg, "utf8"));
    fromDocument(doc); // validate fully before touching the data dir
  } catch (e) {
    fail(`refusing to import ${arg}: ${e.message}`);
  }
  snapshotExisting(dataDir);
  const store = openStore({ dataDir, kind });
  if (!store) fail("PULSEBOARD_STORE=memory cannot be restored into");
  store.save(doc);
  store.close();
  console.error(`[pulseboard] restored ${Object.keys(doc.rooms).length} room(s) ` +
    `into ${store.backend} store at ${store.file}`);
} else {
  fail("usage: backup.mjs export [outfile] | import <infile>");
}
