import { chmodSync, existsSync, mkdirSync } from "node:fs";
import { rm } from "node:fs/promises";
import { join } from "node:path";
import { createHash, randomInt } from "node:crypto";
import { DatabaseSync } from "node:sqlite";

/** Identical to pa-imgateway/app pairing code alphabet (no 0/O, 1/I). */
export const CODE_ALPHABET = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
export const CODE_LENGTH = 8;

export interface PairedDevice {
  id: string;
  name: string;
  platform: string;
  created: number;
  lastSeen: number | null;
  seq: number;
  acked: number;
}

export interface PairCodeRecord {
  code: string;
  expiresAt: number;
}

/**
 * Shared SQLite access to pa-imgateway/app's `app.sqlite` (and optional gateway binding DB)
 * so pa-remote and pa-imgateway-app strictly share ONE unified device identity (GT-02).
 */
export class UnifiedPairStore {
  private readonly appStateDir: string;
  private readonly gatewayStateDir: string;

  constructor(appStateDir: string, gatewayStateDir: string) {
    this.appStateDir = appStateDir;
    this.gatewayStateDir = gatewayStateDir;
  }

  private openAppDb(): DatabaseSync {
    mkdirSync(this.appStateDir, { recursive: true, mode: 0o700 });
    chmodSync(this.appStateDir, 0o700);
    const dbPath = join(this.appStateDir, "app.sqlite");
    const db = new DatabaseSync(dbPath);
    try { chmodSync(dbPath, 0o600); } catch { /* ignore */ }
    db.exec(`
      PRAGMA busy_timeout=5000;
      PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS device (
        id TEXT PRIMARY KEY, name TEXT NOT NULL, platform TEXT NOT NULL, tokenHash TEXT UNIQUE NOT NULL,
        created INTEGER NOT NULL, lastSeen INTEGER, seq INTEGER NOT NULL DEFAULT 0, acked INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS frame (
        device TEXT NOT NULL, seq INTEGER NOT NULL, key TEXT NOT NULL, send TEXT, payload TEXT NOT NULL, PRIMARY KEY (device, seq)
      );
      CREATE TABLE IF NOT EXISTS send (
        device TEXT NOT NULL, key TEXT NOT NULL, state TEXT NOT NULL, lastSeq INTEGER NOT NULL,
        messageIds TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (device, key)
      );
      CREATE TABLE IF NOT EXISTS inbound (device TEXT NOT NULL, clientId TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (device, clientId));
      CREATE TABLE IF NOT EXISTS topic (device TEXT NOT NULL, topic TEXT NOT NULL, key TEXT NOT NULL, PRIMARY KEY (device, topic));
      CREATE TABLE IF NOT EXISTS approval (device TEXT NOT NULL, key TEXT NOT NULL, open INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (device, key));
      CREATE TABLE IF NOT EXISTS pair (code TEXT PRIMARY KEY, created INTEGER NOT NULL, expiresAt INTEGER NOT NULL, consumed INTEGER NOT NULL DEFAULT 0);
      CREATE TABLE IF NOT EXISTS file (
        id TEXT PRIMARY KEY, device TEXT NOT NULL, kind TEXT NOT NULL, mime TEXT NOT NULL, name TEXT,
        size INTEGER NOT NULL, path TEXT NOT NULL, created INTEGER NOT NULL
      );
    `);
    return db;
  }

  createPairCode(ttlMs: number, now = Date.now()): PairCodeRecord {
    const db = this.openAppDb();
    try {
      let code = "";
      for (let attempt = 0; attempt < 16; attempt++) {
        code = Array.from({ length: CODE_LENGTH }, () => CODE_ALPHABET[randomInt(CODE_ALPHABET.length)]).join("");
        const exists = db.prepare("SELECT 1 FROM pair WHERE code=?").get(code);
        if (!exists) break;
      }
      const expiresAt = now + ttlMs;
      db.prepare("INSERT INTO pair (code, created, expiresAt, consumed) VALUES (?, ?, ?, 0)").run(code, now, expiresAt);
      return { code, expiresAt };
    } finally {
      db.close();
    }
  }

  listDevices(): PairedDevice[] {
    const db = this.openAppDb();
    try {
      return db.prepare("SELECT id, name, platform, created, lastSeen, seq, acked FROM device ORDER BY created").all() as unknown as PairedDevice[];
    } finally {
      db.close();
    }
  }

  authenticates(deviceId: string, token: string): boolean {
    const db = this.openAppDb();
    try {
      const tokenHash = createHash("sha256").update(token, "utf8").digest("hex");
      return db.prepare("SELECT 1 FROM device WHERE id=? AND tokenHash=?").get(deviceId, tokenHash) !== undefined;
    } finally {
      db.close();
    }
  }

  async revokeDevice(deviceId: string): Promise<boolean> {
    const db = this.openAppDb();
    let removed = false;
    let files: string[] = [];
    try {
      db.exec("BEGIN IMMEDIATE");
      try {
        files = (db.prepare("SELECT path FROM file WHERE device=?").all(deviceId) as Array<{ path: string }>).map(r => r.path);
        removed = Number(db.prepare("DELETE FROM device WHERE id=?").run(deviceId).changes) > 0;
        for (const table of ["frame", "send", "inbound", "topic", "approval", "file"]) {
          db.prepare(`DELETE FROM ${table} WHERE device=?`).run(deviceId);
        }
        db.exec("COMMIT");
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    } finally {
      db.close();
    }

    await Promise.all(files.map(p => rm(p, { force: true })));
    this.unbindGateway(deviceId);
    return removed;
  }

  private unbindGateway(deviceId: string): void {
    const gwDbPath = join(this.gatewayStateDir, "gateway.sqlite");
    if (!existsSync(gwDbPath)) return;
    try {
      const db = new DatabaseSync(gwDbPath);
      try {
        db.exec("PRAGMA busy_timeout=5000;");
        db.prepare("DELETE FROM bindings WHERE channel='app' AND account='local' AND user_id=?").run(deviceId);
      } finally {
        db.close();
      }
    } catch {
      // Gateway DB schema may not be initialized yet.
    }
  }
}
