import { fail as invariantFailure } from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { edgeHistory } from "./edge-history.ts";
import { UnifiedPairStore } from "./pair-store.ts";
import type { ResolvedConfig } from "./config.ts";
import { edgeSource, isNotification, lastReading, liveEntity, observedAt, position, stream, type EdgeSink } from "./edge-source.ts";

type Fields = Record<string, unknown>;
const day = 86_400_000;
const validId = (v: unknown): v is string => typeof v === "string" && /^[a-z0-9_-]{1,128}$/i.test(v);
function rows(batch: unknown): Fields[] {
  return Array.isArray(batch) ? batch.filter(item => item && validId(item.id)).slice(0, 16) : [];
}

// Keep queues in the pairing database. Token rotation and revocation invalidate the
// entire old generation atomically, including when done through the IM adapter CLI.
export function createEdge(config: ResolvedConfig) {
  const db = new UnifiedPairStore(config.appStateDir, config.gatewayStateDir).openAppDb();
  const forget = `
    DELETE FROM edge_node WHERE device=OLD.id;
    DELETE FROM edge_command WHERE device=OLD.id;
    DELETE FROM edge_report WHERE device=OLD.id;`;
  db.exec(`
    CREATE TABLE IF NOT EXISTS edge_node (
      device TEXT PRIMARY KEY, generation TEXT NOT NULL, seen INTEGER NOT NULL, capabilities TEXT
    );
    CREATE TABLE IF NOT EXISTS edge_command (
      id TEXT PRIMARY KEY, device TEXT NOT NULL, expires INTEGER NOT NULL, request TEXT, result TEXT
    );
    CREATE INDEX IF NOT EXISTS edge_command_pending ON edge_command(device,expires) WHERE result IS NULL;
    CREATE TABLE IF NOT EXISTS edge_report (
      seq INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT NOT NULL, id TEXT NOT NULL, at INTEGER NOT NULL,
      kind TEXT NOT NULL, entity TEXT, body TEXT NOT NULL, forwarded INTEGER DEFAULT 0, UNIQUE(device,id)
    );
    CREATE INDEX IF NOT EXISTS edge_report_time ON edge_report(at);
    CREATE INDEX IF NOT EXISTS edge_report_stream ON edge_report(device,entity,${stream},${position},seq) WHERE kind='report';
    CREATE TRIGGER IF NOT EXISTS edge_forget AFTER DELETE ON device BEGIN ${forget} END;
    CREATE TRIGGER IF NOT EXISTS edge_rotate AFTER UPDATE OF tokenHash ON device
      WHEN OLD.tokenHash <> NEW.tokenHash BEGIN ${forget} END;
  `);
  const history = edgeHistory(db);
  let sink: EdgeSink | undefined;
  let closed = false;
  let pruneAt = 0;
  const nodes = () => db.prepare(`SELECT e.device AS id,d.name,d.platform,e.seen,e.capabilities
    FROM edge_node e JOIN device d ON d.id=e.device ORDER BY seen DESC`).all()
    .map(row => ({ id: String(row.id), name: row.name, platform: row.platform, lastSync: Number(row.seen),
      recentlySeen: Date.now() - Number(row.seen) < 90_000,
      capabilities: row.capabilities ? JSON.parse(String(row.capabilities)) : undefined }));

  function result(device: string, commandId: string) {
    const row = db.prepare("SELECT result,expires FROM edge_command WHERE device=? AND id=?").get(device,commandId);
    if (!row) return { status: "unknown", commandId };
    if (row.result) {
      const answer = JSON.parse(String(row.result));
      return { status: answer.ok ? "completed" : "failed", commandId, ...answer };
    }
    return { status: Number(row.expires) > Date.now() ? "pending" : "expired_or_unknown", commandId, expiresAt: row.expires };
  }

  async function invoke(tool: string, args: Fields) {
    const { node, ...input } = args;
    const all = nodes();
    if (tool === "node" && (!input.action || input.action === "list")) return all.map(({ capabilities, ...item }) => item);
    const device = (node && node !== "mobile" ? all.find(n => n.id === node) : all.length === 1 && all[0]);
    if (!device) return { error: all.length ? "请用 node.list 确认节点 ID" : "没有已同步的手机节点" };
    if (tool === "node") {
      if (input.action === "result" && typeof input.commandId === "string") return result(device.id,input.commandId);
      if (input.action === "capabilities") return device;
      return { error: "需要 capabilities 或 result 和 commandId" };
    }
    if (!["script","observe","service","watch"].includes(tool)) throw Error("Unknown edge tool");
    const request = JSON.stringify({ ...input, tool });
    if (Buffer.byteLength(request) > 256 * 1024) return { error: "命令超过 256 KiB" };
    const commandId = randomUUID();
    const created = Date.now(), expires = created + 60_000;
    db.exec("BEGIN IMMEDIATE");
    try {
      const inserted = db.prepare(`INSERT INTO edge_command(id,device,expires,request)
        SELECT ?,device,?,? FROM edge_node WHERE device=?`).run(commandId,expires,request,device.id);
      if (!inserted.changes) {
        db.exec("ROLLBACK");
        return { error: "该设备已解除配对" };
      }
      history.created(commandId, device.id, tool, created, expires);
      db.exec("COMMIT");
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
    // Do not infer success from HTTP delivery. Late replies remain available via node.result.
    const until = Date.now() + (device.recentlySeen ? 24_000 : 0);
    while (!closed) {
      const reply = result(device.id,commandId);
      if (reply.status !== "pending" || Date.now() >= until) {
        // A trip matters most when the phone is briefly out of reach. Its last report
        // carries its own time and never looks like a completed reading.
        const last = reply.status !== "completed" && tool === "observe" && input.action === "read" &&
          input.entity === liveEntity && lastReading(db,device.id,liveEntity);
        return { ...reply, node: device.id, ...(last ? { last } : {}) };
      }
      await sleep(250);
    }
    return { status: "unknown", commandId };
  }

  async function sync(device: string, token: string, input: Fields, offerCommands = true) {
    const now = Date.now();
    const tokenHash = createHash("sha256").update(token).digest("hex");
    const ackResults: string[] = [], ackReports: string[] = [];
    const events: {seq:number; storedId:string; reports:string[]; event:Parameters<EdgeSink["event"]>[0]}[] = [];
    let generation: string;
    db.exec("BEGIN IMMEDIATE");
    try {
      if (!db.prepare("SELECT 1 FROM device WHERE id=? AND tokenHash=?").get(device,tokenHash)) {
        db.exec("ROLLBACK");
        return;
      }
      if (input.receipt && typeof input.receipt === "object") {
        const receipt = input.receipt as Fields;
        if (validId(receipt.id)) history.received(device,receipt,now);
        db.exec("COMMIT");
        return { v:1, ackResults, ackReports, commands:[] };
      }
      if (now >= pruneAt) {
        db.prepare("DELETE FROM edge_command WHERE expires<?").run(now-day);
        db.prepare(`DELETE FROM edge_report WHERE ${observedAt}<?`).run(now-7*day);
        history.prune(now);
        pruneAt = now+3_600_000;
      }
      const cap = input.capabilities ? JSON.stringify(input.capabilities) : null;
      const current = db.prepare(`INSERT INTO edge_node VALUES(?,?,?,?)
        ON CONFLICT(device) DO UPDATE SET seen=excluded.seen,capabilities=coalesce(excluded.capabilities,capabilities)
        RETURNING generation`).get(device,randomUUID(),now,cap);
      generation = String((current ?? invariantFailure("Expected current")).generation);
      for (const row of rows(input.results)) {
        if (typeof row.ok !== "boolean") continue;
        const encoded = JSON.stringify(!row.ok ? {ok:false,error:row.error}
          : row.redacted === true ? {ok:true,redacted:true} : {ok:true,value:row.value});
        db.prepare("UPDATE edge_command SET result=?, request=NULL WHERE device=? AND id=? AND result IS NULL")
          .run(encoded,device,String(row.id));
        history.result(device,row,now);
        ackResults.push(String(row.id));
      }
      for (const row of rows(input.reports)) {
        const id = String(row.id);
        const kind = row.kind;
        const data = row.data && typeof row.data === "object" && !Array.isArray(row.data)
          ? row.data as Fields : { value: row.data };
        const entity = typeof data.entity === "string" ? data.entity.slice(0,120) : null;
        // A queued notification rule may finish after a newer update. Keep the
        // listener's sample time, distinct from the outbox and host clocks.
        const notice = kind === "report" && isNotification(data) ? data : undefined;
        const at = notice ? notice.at : Number(row.at);
        if (!Number.isSafeInteger(at) || at > now + 60_000 || at < now - (kind === "wake" ? 600_000 : day)
            || (kind !== "report" && kind !== "wake")) {
          history.report(device,row,data.at,input.sentAt,now,"rejected");
          ackReports.push(id);
          continue;
        }
        if (kind === "report" && data.freshnessOnly === true) {
          const latest = db.prepare(`SELECT seq,body,${observedAt} AS fresh FROM edge_report
            WHERE device=? AND entity=? AND kind='report' ORDER BY fresh DESC,seq DESC LIMIT 1`).get(device,entity);
          if (latest && at > Number(latest.fresh) && isDeepStrictEqual(JSON.parse(String(latest.body)).data.state,data.state)) {
            db.prepare("UPDATE edge_report SET body=json_set(body,'$.observedAt',?) WHERE seq=?").run(at,latest.seq);
          }
          history.report(device,row,data.at,input.sentAt,now,"refresh");
          ackReports.push(id);
          continue;
        }
        const summary = kind === "wake" ? String(row.reason ?? "手机自动化请求关注").slice(0,300)
          : entity ? `手机状态更新：${entity}` : "手机程序已上报";
        // Several Android rules can report the same listener event. Keep its
        // first storage identity while acknowledging every outbox delivery.
        const prior = notice && db.prepare(`SELECT * FROM edge_report WHERE device=? AND kind='report'
          AND entity='phone.notifications' AND ${stream}=? AND ${position}=? AND json_extract(body,'$.data.source')='android'`)
          .get(device,notice.instance,notice.revision);
        if (!prior) db.prepare("INSERT OR IGNORE INTO edge_report(device,id,at,kind,entity,body) VALUES(?,?,?,?,?,?)")
          .run(device,id,at,kind,entity,JSON.stringify({ summary,data }));
        const stored = prior ?? db.prepare("SELECT * FROM edge_report WHERE device=? AND id=?").get(device,id) ?? invariantFailure("Expected db.prepare");
        history.report(device,row,data.at,input.sentAt,now,stored.id !== id || stored.forwarded ? "duplicate" : "queued");
        if (stored.forwarded) ackReports.push(id);
        else {
          const saved = JSON.parse(String(stored.body));
          const queued = events.find(entry => entry.seq === stored.seq);
          if (queued) {
            queued.reports.push(id);
            continue;
          }
          events.push({ seq:Number(stored.seq), storedId:String(stored.id), reports:[id], event:{
            id: `${generation}-${stored.id}`, kind:String(stored.kind), at:new Date(Number(stored.at)).toISOString(),
            summary:saved.summary, refs:["mobile-edge:"+stored.seq], data:{...saved.data,node:device},
          } });
        }
      }
      db.exec("COMMIT");
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
    // Only acknowledge reports after the sense gateway has durably queued them.
    // A lost reply retries the same event ID, which the gateway also deduplicates.
    for (const { seq, storedId, event, reports } of events) {
      if (!sink) break;
      if (!db.prepare("SELECT 1 FROM edge_report WHERE seq=?").get(seq)) return;
      await sink.event(event);
      db.prepare("UPDATE edge_report SET forwarded=1 WHERE seq=?").run(seq);
      history.forwarded(device,storedId,Date.now());
      ackReports.push(...reports);
    }
    if (!db.prepare("SELECT 1 FROM edge_node WHERE device=? AND generation=?").get(device,generation)) return;
    if (!offerCommands) return { v:1, ackResults, ackReports, commands:[] };
    const offeredAt = Date.now();
    const commands = db.prepare(`SELECT id,expires AS expiresAt,request FROM edge_command
      WHERE device=? AND expires>? AND result IS NULL ORDER BY rowid LIMIT 1`).all(device,offeredAt)
      .map(row => ({ id: row.id, expiresAt: row.expiresAt, receiptRequested: true, request: JSON.parse(String(row.request)) }));
    for (const command of commands) history.offered(device,String(command.id),offeredAt);
    return { v:1, ackResults, ackReports, commands };
  }

  return { sync, invoke, source: edgeSource(db, value => { sink = value; }), close() { closed = true; db.close(); } };
}
