import type { DatabaseSync } from "node:sqlite";

type Fields = Record<string, unknown>;
const clock = (x: unknown) => Number.isSafeInteger(x) && Number(x) > 0 ? Number(x) : null;
const ttl = 14 * 86_400_000;

/** In the same transactions as the associated queue operations. Never copy request or result bodies. */
export function edgeHistory(db: DatabaseSync) {
  const clear = `
    DELETE FROM edge_command_history WHERE device=OLD.id;
    DELETE FROM edge_transfer WHERE device=OLD.id;`;
  db.exec(`
    CREATE TABLE IF NOT EXISTS edge_command_history (
      id TEXT PRIMARY KEY, device TEXT NOT NULL, tool TEXT NOT NULL,
      createdAt INTEGER NOT NULL, expiresAt INTEGER NOT NULL, offeredAt INTEGER, offers INTEGER NOT NULL DEFAULT 0,
      receivedAt INTEGER, acknowledgedAt INTEGER, startedAt INTEGER, finishedAt INTEGER, receiptAt INTEGER, outcome TEXT
    );
    CREATE INDEX IF NOT EXISTS edge_history_created ON edge_command_history(createdAt);
    CREATE TABLE IF NOT EXISTS edge_transfer (
      device TEXT NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL, sampledAt INTEGER, queuedAt INTEGER,
      sentAt INTEGER, receivedAt INTEGER NOT NULL, forwardedAt INTEGER, state TEXT NOT NULL,
      PRIMARY KEY(device,id)
    );
    CREATE INDEX IF NOT EXISTS edge_transfer_time ON edge_transfer(receivedAt);
    CREATE TRIGGER IF NOT EXISTS edge_history_forget AFTER DELETE ON device BEGIN ${clear} END;
    CREATE TRIGGER IF NOT EXISTS edge_history_rotate AFTER UPDATE OF tokenHash ON device
      WHEN OLD.tokenHash <> NEW.tokenHash BEGIN ${clear} END;
  `);
  const transfer = db.prepare(`INSERT OR IGNORE INTO edge_transfer
    (device,id,kind,sampledAt,queuedAt,sentAt,receivedAt,state) VALUES(?,?,?,?,?,?,?,?)`);
  const receipt = db.prepare(`UPDATE edge_command_history SET receivedAt=coalesce(receivedAt,?),startedAt=?,finishedAt=?,receiptAt=?,outcome=?
    WHERE device=? AND id=? AND receiptAt IS NULL`);
  return {
    prune(now: number) {
      db.prepare("DELETE FROM edge_command_history WHERE createdAt<?").run(now - ttl);
      db.prepare("DELETE FROM edge_transfer WHERE receivedAt<?").run(now - ttl);
    },
    created(id: string, device: string, tool: string, now: number, expires: number) {
      db.prepare("INSERT INTO edge_command_history (id,device,tool,createdAt,expiresAt) VALUES(?,?,?,?,?)")
        .run(id,device,tool,now,expires);
    },
    offered(device: string, id: string, now: number) {
      db.prepare("UPDATE edge_command_history SET offeredAt=coalesce(offeredAt,?),offers=offers+1 WHERE device=? AND id=?")
        .run(now,device,id);
    },
    received(device: string, row: Fields, now: number) {
      const received = clock(row.receivedAt);
      if (!received) return;
      db.prepare(`UPDATE edge_command_history SET receivedAt=coalesce(receivedAt,?), acknowledgedAt=?
        WHERE device=? AND id=? AND offeredAt IS NOT NULL AND acknowledgedAt IS NULL`)
        .run(received,now,device,String(row.id));
    },
    result(device: string, row: Fields, now: number) {
      const outcome = row.ok ? "completed" : row.error === "expired" ? "expired_on_device"
        : row.error === "outcome_unknown" ? "outcome_unknown" : "failed";
      receipt.run(clock(row.receivedAt),clock(row.startedAt),clock(row.finishedAt),now,outcome,device,String(row.id));
    },
    report(device: string, row: Fields, sample: unknown, sentAt: unknown, now: number, state: string) {
      transfer.run(device,String(row.id),row.kind === "wake" ? "wake" : "report",
        clock(sample),clock(row.at),clock(sentAt),now,state);
    },
    forwarded(device: string, id: string, now: number) {
      db.prepare("UPDATE edge_transfer SET state='forwarded',forwardedAt=? WHERE device=? AND id=? AND state='queued'")
        .run(now,device,id);
    },
  };
}
