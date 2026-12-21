#!/usr/bin/env node
import { DatabaseSync } from "node:sqlite";
import { parseArgs } from "node:util";
import { join } from "node:path";
import { dataRootDirectory } from "../src/core/config.ts";

const { values } = parseArgs({ options: {
  "data-dir": { type:"string" }, hours: { type:"string", default:"48" }, limit: { type:"string", default:"20" },
} });
const hours = Number(values.hours), limit = Number(values.limit);
if (!(Number.isInteger(hours) && hours >= 1 && hours <= 336 && Number.isInteger(limit) && limit > 0 && limit <= 500)) {
  throw Error("使用 --hours 1..336 和 --limit 1..500");
}
const data = dataRootDirectory(values["data-dir"]);
const db = new DatabaseSync(join(data,"pa-imgateway/app/app.sqlite"), { readOnly:true });
db.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=3000");
const now = Date.now(), since = now - hours * 3600000;
const has = (table:string) => !!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(table);

function summary(values: number[]) {
  values.sort((a,b)=>a-b);
  return { n:values.length, p50:values[Math.ceil(values.length*.5)-1] ?? null,
    p95:values[Math.ceil(values.length*.95)-1] ?? null, max:values.at(-1) ?? null,
    over60s:values.filter(x=>x>60_000).length, negative:values.filter(x=>x<0).length };
}
const devices = db.prepare("SELECT id,platform,lastSeen,seq,acked FROM device ORDER BY created").all().map((d,index)=>{
  const id=String(d.id);
  const links = has("app_connection") ? db.prepare(`SELECT runtime,version,build,path,openedAt,lastIn,endedAt,reason,code
    FROM app_connection WHERE device=? AND (openedAt>=? OR endedAt>=? OR endedAt IS NULL)
    ORDER BY id DESC LIMIT ?`).all(id,since,since,limit) : null;
  const attempts = has("app_link_event") ? db.prepare(`SELECT at,kind,path,attempt,delayMs,code,receivedAt,elapsed
    FROM app_link_event WHERE device=? AND receivedAt>=? ORDER BY at DESC,rowid DESC LIMIT ?`).all(id,since,limit) : null;
  const syncAt=has("edge_node") ? db.prepare("SELECT seen FROM edge_node WHERE device=?").get(id)?.seen : null;
  const commands = has("edge_command_history") ? db.prepare(`SELECT id,tool,createdAt,expiresAt,offeredAt,offers,receivedAt,acknowledgedAt,
      startedAt,finishedAt,receiptAt,receiptAt>expiresAt AS late,
      coalesce(outcome,CASE WHEN expiresAt>? THEN CASE WHEN receivedAt IS NULL THEN 'pending' ELSE 'received' END WHEN offeredAt IS NULL THEN 'expired_not_offered'
        WHEN receivedAt IS NULL THEN 'expired_unconfirmed' ELSE 'missing_receipt' END) AS status
    FROM edge_command_history WHERE device=? AND createdAt>=? ORDER BY createdAt DESC`).all(now,id,since) : null;
  const reports = has("edge_transfer") ? db.prepare(`SELECT kind,sampledAt,queuedAt,sentAt,receivedAt,forwardedAt,state
    FROM edge_transfer WHERE device=? AND receivedAt>=? ORDER BY receivedAt DESC,rowid DESC`).all(id,since) : null;
  const delta = (a:string,b:string) => summary((reports??[]).flatMap(r =>
    r.state==="forwarded" && typeof r[a]==="number" && typeof r[b]==="number" ? [Number(r[b])-Number(r[a])] : []));
  const totals=(rows:Record<string,unknown>[],key:string)=>Object.fromEntries(
    Object.entries(Object.groupBy(rows,r=>String(r[key]))).map(([k,v])=>[k,v?.length]));
  const latestClient = has("app_connection") ? db.prepare(`SELECT runtime,version,build,path,openedAt,endedAt,reason
    FROM app_connection WHERE device=? ORDER BY id DESC LIMIT 1`).get(id) : null;
  return { device:index+1,platform:d.platform,latestClient:latestClient??null,lastHello:d.lastSeen,lastEdgeSync:syncAt??null,seq:d.seq,acked:d.acked,
    connections:links,phoneEvents:attempts,
    files:has("hub_transfer") ? db.prepare(`SELECT dest,state,count(*) AS n,sum(size) AS bytes,sum(offset) AS confirmed
      FROM hub_transfer WHERE device=? AND touched>=? GROUP BY dest,state`).all(id,since) : null,
    transfers:reports && { counts:totals(reports,"state"), ms:{
      sampleToQueue:delta("sampledAt","queuedAt"),queueToSend:delta("queuedAt","sentAt"),
      sendToHost:delta("sentAt","receivedAt"),hostToSense:delta("receivedAt","forwardedAt"),
      sampleToHost:delta("sampledAt","receivedAt") },recent:reports.slice(0,limit) },
    commands:commands && { counts:totals(commands,"status"),recent:commands.slice(0,limit) } };
});
db.close();
console.log(JSON.stringify({ now,since,crossClock:["sendToHost","sampleToHost"],devices }, null, 2));
