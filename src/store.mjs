// Durable persistence for PulseBoard pilot state.
//
// Backend choice: SQLite via `node:sqlite` where available (unflagged
// since Node 22.13; CI Node 22), atomic JSON file store as fallback
// (Node 20 has no `node:sqlite` at all; CI Node 20). One on-disk
// document either way: { version, savedAt, seq, rooms } — presence is
// ephemeral and never persisted; notes are E2E envelopes (ciphertext)
// only, exactly as held in memory. `backup`/`restore` export/import
// that document as JSON, which also bridges the two backends.
//
// JSON durability: write temp file -> fsync -> rotate current to .bak
// -> rename temp into place -> fsync directory. A crash mid-save
// leaves either the old main, the .bak, or the new main — never a torn
// file as the only copy. SQLite durability: WAL + synchronous=FULL,
// single-row upsert in a transaction.
//
// Corruption policy (both backends): never crash-loop, never silently
// wipe. JSON falls back to .bak; an unreadable store file is
// quarantined as `<file>.corrupt-<timestamp>` for manual recovery and
// the board re-seeds, with a loud log line.
import { createRequire } from "node:module";
import {
  copyFileSync, existsSync, fsyncSync, mkdirSync, openSync, closeSync,
  readFileSync, renameSync, writeFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export const STORE_VERSION = 1;
const repoRoot = fileURLToPath(new URL("..", import.meta.url));

export function resolveDataDir(env = process.env) {
  return env.PULSEBOARD_DATA_DIR
    ? resolve(env.PULSEBOARD_DATA_DIR)
    : join(repoRoot, "data");
}

/** DatabaseSync constructor, or null where node:sqlite is unavailable. */
export function loadSqlite() {
  try {
    return createRequire(import.meta.url)("node:sqlite").DatabaseSync;
  } catch {
    return null; // Node 20: ERR_UNKNOWN_BUILTIN_MODULE
  }
}

/** Strip ephemeral presence; deep-copy so callers can't mutate the doc. */
export function toDocument(state, seq) {
  const rooms = {};
  for (const [name, r] of Object.entries(state.rooms)) {
    rooms[name] = {
      name: r.name ?? name,
      tasks: structuredClone(r.tasks ?? []),
      activity: structuredClone(r.activity ?? []),
      notes: structuredClone(r.notes ?? []), // envelopes only
    };
  }
  return { version: STORE_VERSION, savedAt: new Date().toISOString(), seq, rooms };
}

/**
 * Validate + migrate a parsed document. Accepts v1 and the pre-versioning
 * v0 shape (bare { rooms }). Returns { seq, rooms } with presence reset,
 * or throws on anything unusable / from the future.
 */
export function fromDocument(doc) {
  if (!doc || typeof doc !== "object" || Array.isArray(doc))
    throw new Error("store document is not an object");
  const version = doc.version ?? 0;
  if (version > STORE_VERSION)
    throw new Error(`store version ${version} is newer than supported ${STORE_VERSION}`);
  if (!doc.rooms || typeof doc.rooms !== "object" || Array.isArray(doc.rooms))
    throw new Error("store document has no rooms object");
  const rooms = {};
  for (const [name, r] of Object.entries(doc.rooms)) {
    if (!r || typeof r !== "object") throw new Error(`room "${name}" is not an object`);
    for (const k of ["tasks", "activity", "notes"])
      if (!Array.isArray(r[k])) throw new Error(`room "${name}".${k} is not an array`);
    for (const n of r.notes) {
      const e = n?.envelope;
      if (!e || e.v !== 1 || typeof e.ct !== "string" ||
          typeof e.salt !== "string" || typeof e.iv !== "string")
        throw new Error(`room "${name}" has a note without a valid E2E envelope`);
    }
    rooms[name] = {
      name: typeof r.name === "string" ? r.name : name,
      tasks: r.tasks, activity: r.activity, notes: r.notes,
      presence: {}, // ephemeral: nobody is online after a restart
    };
  }
  return { seq: Number.isSafeInteger(doc.seq) ? doc.seq : 0, rooms };
}

function fsyncDir(dir) {
  try {
    const fd = openSync(dir, "r");
    try { fsyncSync(fd); } finally { closeSync(fd); }
  } catch { /* some platforms/filesystems refuse directory fsync */ }
}

function atomicWriteJson(file, text) {
  const tmp = `${file}.tmp-${process.pid}`;
  writeFileSync(tmp, text);
  const fd = openSync(tmp, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
  if (existsSync(file)) renameSync(file, `${file}.bak`);
  renameSync(tmp, file);
  fsyncDir(dirname(file));
}

function quarantine(file, log) {
  const dest = `${file}.corrupt-${new Date().toISOString().replace(/[:.]/g, "-")}`;
  try { renameSync(file, dest); } catch { return null; }
  log(`[pulseboard] quarantined unreadable store file -> ${dest}`);
  return dest;
}

class JsonStore {
  constructor(dir, log) {
    this.backend = "json";
    this.dir = dir;
    this.file = join(dir, "state.json");
    this.log = log;
  }
  load() {
    for (const candidate of [this.file, `${this.file}.bak`]) {
      if (!existsSync(candidate)) continue;
      try {
        const doc = JSON.parse(readFileSync(candidate, "utf8"));
        const loaded = fromDocument(doc);
        if (candidate !== this.file)
          this.log(`[pulseboard] recovered state from backup ${candidate}`);
        return loaded;
      } catch (e) {
        this.log(`[pulseboard] store file ${candidate} unreadable: ${e.message}`);
        quarantine(candidate, this.log);
      }
    }
    return null; // first run, or everything quarantined -> caller seeds
  }
  save(doc) {
    mkdirSync(this.dir, { recursive: true });
    atomicWriteJson(this.file, JSON.stringify(doc));
  }
  readDocument() {
    for (const candidate of [this.file, `${this.file}.bak`]) {
      if (!existsSync(candidate)) continue;
      const doc = JSON.parse(readFileSync(candidate, "utf8"));
      fromDocument(doc); // validate before handing out a backup
      return doc;
    }
    return null;
  }
  close() {}
}

class SqliteStore {
  constructor(dir, log, DatabaseSync) {
    this.backend = "sqlite";
    this.dir = dir;
    this.file = join(dir, "state.db");
    this.log = log;
    mkdirSync(dir, { recursive: true });
    try {
      this.db = this.open(DatabaseSync);
    } catch (e) {
      // Not a database / corrupt header: quarantine and start fresh
      // rather than crash-looping on every boot.
      this.log(`[pulseboard] sqlite store unreadable: ${e.message}`);
      for (const suffix of ["", "-wal", "-shm"])
        if (existsSync(this.file + suffix)) quarantine(this.file + suffix, log);
      this.db = this.open(DatabaseSync);
    }
  }
  open(DatabaseSync) {
    const db = new DatabaseSync(this.file);
    try {
      db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;");
      const check = db.prepare("PRAGMA integrity_check").get();
      const verdict = check && Object.values(check)[0];
      if (verdict !== "ok") throw new Error(`integrity_check: ${verdict}`);
      db.exec(`CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
               CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK (id = 1),
                 doc TEXT NOT NULL, updated_at TEXT NOT NULL);`);
      db.prepare("INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', ?)")
        .run(String(STORE_VERSION));
      return db;
    } catch (e) {
      try { db.close(); } catch {}
      throw e;
    }
  }
  load() {
    const row = this.db.prepare("SELECT doc FROM state WHERE id = 1").get();
    if (!row) return null;
    try {
      return fromDocument(JSON.parse(row.doc));
    } catch (e) {
      // Valid SQLite, invalid document (e.g. future version): fail loud
      // instead of quarantining a database we merely don't understand.
      throw new Error(`persisted state in ${this.file} is unusable: ${e.message}`);
    }
  }
  save(doc) {
    this.db.prepare(
      `INSERT INTO state (id, doc, updated_at) VALUES (1, ?, ?)
       ON CONFLICT(id) DO UPDATE SET doc = excluded.doc, updated_at = excluded.updated_at`,
    ).run(JSON.stringify(doc), doc.savedAt);
  }
  readDocument() {
    const row = this.db.prepare("SELECT doc FROM state WHERE id = 1").get();
    if (!row) return null;
    const doc = JSON.parse(row.doc);
    fromDocument(doc);
    return doc;
  }
  close() {
    try { this.db.exec("PRAGMA wal_checkpoint(TRUNCATE)"); } catch {}
    try { this.db.close(); } catch {}
  }
}

/**
 * Open a store. kind: "auto" | "sqlite" | "json" | "memory".
 * Auto prefers an existing on-disk format (so downgrading Node doesn't
 * orphan a JSON store, and vice versa), then SQLite where available.
 */
export function openStore({ dataDir, kind = "auto", log = console.error } = {}) {
  const dir = dataDir ?? resolveDataDir();
  if (kind === "memory") return null;
  if (!["auto", "sqlite", "json"].includes(kind))
    throw new Error(`unknown PULSEBOARD_STORE "${kind}" (auto|sqlite|json|memory)`);
  const DatabaseSync = loadSqlite();
  let chosen = kind;
  if (chosen === "auto") {
    if (existsSync(join(dir, "state.json")) && !existsSync(join(dir, "state.db")))
      chosen = "json";
    else chosen = DatabaseSync ? "sqlite" : "json";
  }
  if (chosen === "sqlite") {
    if (!DatabaseSync)
      throw new Error("PULSEBOARD_STORE=sqlite but node:sqlite is unavailable " +
        `(Node ${process.version}); use Node >= 22.13 or PULSEBOARD_STORE=json`);
    return new SqliteStore(dir, log, DatabaseSync);
  }
  return new JsonStore(dir, log);
}

/** Copy an existing store file aside before a destructive restore. */
export function snapshotExisting(dir, log = console.error) {
  const stamp = new Date().toISOString().replace(/[:.]/g, "-");
  for (const name of ["state.db", "state.json"]) {
    const src = join(dir, name);
    if (existsSync(src)) {
      const dest = join(dir, `pre-restore-${stamp}-${name}`);
      copyFileSync(src, dest);
      log(`[pulseboard] previous state saved to ${dest}`);
      return dest;
    }
  }
  return null;
}
