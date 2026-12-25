import type { DatabaseSync } from "node:sqlite";

export interface EdgeSink {
  state(value: {status:"connected"}): void;
  event(value: {
    id: string; kind: string; at: string; summary: string; refs: string[]; data: Record<string,unknown>;
  }): Promise<void>;
}
type Range = { from?: string; to?: string };
type Report = { seq: number; at: number; device: string; kind: string; entity: string | null; body: string };
const stamp = (at: number) => new Date(at).toISOString();
// The row timestamp always records the change. Quiet renewals advance only
// the observation clock, so historical searches and change counts stay stable.
export const observedAt = "coalesce(json_extract(body,'$.observedAt'),at)";
// Use the listener's order, not the order in which watch workers finished.
export const stream = "CASE WHEN entity='phone.notifications' THEN json_extract(body,'$.data.instance') ELSE '' END";
export const position = "CASE WHEN entity='phone.notifications' THEN json_extract(body,'$.data.revision') ELSE at END";
// Listener events can share a millisecond. Within one posting the revision decides, otherwise the last arrival.
const revision = "CASE WHEN entity='phone.notifications' THEN json_extract(body,'$.data.revision') END";
const notices = new Set(["notification.posted","notification.updated","notification.removed"]);
type Notice = { instance: string; revision: number; at: number; state: { key: string; app: string; title?: string }; event: string };

export function isNotification(data: Record<string,unknown>): data is Record<string,unknown> & Notice {
  const state = data.state as Notice["state"] | undefined;
  return data.entity === "phone.notifications" && data.source === "android" &&
    typeof data.event === "string" && notices.has(data.event) &&
    typeof data.instance === "string" && !!data.instance && typeof data.revision === "number" &&
    Number.isSafeInteger(data.revision) && data.revision > 0 && Number.isSafeInteger(data.at) &&
    typeof state?.key === "string" && !!state.key && typeof state.app === "string" && !!state.app;
}

function item(row: Report) {
  const { summary, data } = JSON.parse(row.body);
  return { ref: "mobile-edge:"+row.seq, at: stamp(row.at), kind: row.kind, title: summary,
    text: JSON.stringify(data), meta: { node: row.device, entity: row.entity } };
}

/** Rides, trains, flights and navigation shown as live cards. A snapshot of every card on screen. */
export const liveEntity = "phone.live_activities";
// The full cards stay readable by ref. Recurring context gets the visible sentences.
function liveCards(state: unknown[]) {
  return state.slice(0,4).flatMap(card => {
    if (!card || typeof card !== "object") return [];
    const { app, business, lines } = card as { app?: unknown; business?: unknown; lines?: unknown };
    const text = Array.isArray(lines) ? lines.filter(line => typeof line === "string").join(" · ").slice(0,240) : "";
    return [{ app, ...(business ? { business } : {}), text }];
  });
}
/** The newest state a phone reported by itself, for when it cannot be asked. */
export function lastReading(db: DatabaseSync, device: string, entity: string) {
  const row = db.prepare(`SELECT seq,body,${observedAt} AS at FROM edge_report
    WHERE device=? AND entity=? AND kind='report' ORDER BY ${observedAt} DESC,seq DESC LIMIT 1`).get(device,entity);
  if (!row) return;
  const at = Number(row.at);
  return { ref: "mobile-edge:"+row.seq, at: stamp(at), stale: Date.now()-at > 30*60_000,
    state: JSON.parse(String(row.body)).data.state };
}

export function edgeSource(db: DatabaseSync, attach: (sink?: EdgeSink) => void) {
  // Time neighbours must belong to the same device and stream. Android can
  // reuse a notification key after removal, even in a different conversation.
  function adjacent(row: Report, count: number, before: boolean) {
    if (!row.entity || row.kind !== "report") return [];
    const notification = row.entity === "phone.notifications";
    const { data } = JSON.parse(row.body);
    const post = "notification.posted", removed = "notification.removed";
    if (notification && (!isNotification(data) || data.event === (before ? post : removed))) return [];
    const order = before ? "DESC" : "ASC";
    const rows = db.prepare(`SELECT * FROM edge_report WHERE device=? AND entity=? AND kind='report' AND ${stream}=?
      AND (${position},seq) ${before ? "<" : ">"} (?,?)
      ORDER BY ${position} ${order},seq ${order} LIMIT ?`).all(
      row.device,row.entity,notification ? data.instance : "",notification ? data.revision : row.at,row.seq,count
    ) as unknown as Report[];
    const related = [];
    for (const other of rows) {
      const next = JSON.parse(other.body).data;
      if (notification && (!isNotification(next) ||
        next.event === (before ? removed : post) || next.state?.key !== data.state.key ||
        next.state.app !== data.state.app || next.state.title !== data.state.title)) break;
      related.push(item(other));
      if (notification && next.event === (before ? post : removed)) break;
    }
    return before ? related.reverse() : related;
  }

  function search(query: string, range: Range, limit: number) {
    return (db.prepare(`SELECT * FROM edge_report WHERE at>=? AND at<? AND instr(lower(body),lower(?))>0
      ORDER BY at DESC,seq DESC LIMIT ?`).all(range.from ? Date.parse(range.from) : 0,
      range.to ? Date.parse(range.to) : Number.MAX_SAFE_INTEGER,query,limit) as unknown as Report[]).map(item);
  }

  return {
    id: "mobile-edge", label: "手机边缘节点",
    capabilities: { push:true, days:true, read:true, search:true, observations:["entities"], events:["report","wake"] },
    start(sink: EdgeSink) { attach(sink); sink.state({status:"connected"}); },
    stop() { attach(); },
    read(ref: string, around = 0) {
      const match = /^mobile-edge:(\d+)$/.exec(ref);
      if (!match) return [];
      const row = db.prepare("SELECT * FROM edge_report WHERE seq=?").get(Number(match[1])) as unknown as Report | undefined;
      if (!row) return [];
      const count = Math.min(5, Math.trunc(around));
      return count > 0 ? [item(row), ...adjacent(row,count,true), ...adjacent(row,count,false)] : [item(row)];
    },
    search, days: (range: Range) => search("",range,50),
    // Event ids start with the pairing generation, which revocation and token rotation remove.
    retained: (id: string) => !!db.prepare("SELECT 1 FROM edge_node WHERE generation=?").get(id.slice(0,36)),
    observe(since?: string) {
      const last = db.prepare(`SELECT max(${observedAt}) AS at FROM edge_report`).get()?.at;
      if (!last) return;
      // Recent changes are a compact index. Notification bodies and arbitrary
      // script output stay out of recurring model context.
      const changes = since ? db.prepare(`SELECT kind, count(*) AS n, max(at) AS recent, seq
        FROM edge_report WHERE at>=? GROUP BY kind`).all(Date.parse(since)).map(change => ({
          event: String(change.kind), count: Number(change.n),
          latest: { ref: "mobile-edge:"+change.seq, at: stamp(Number(change.recent)), kind: String(change.kind), text: "手机已上报" },
        })) : [];
      const latest = db.prepare(`SELECT seq,device,kind,entity,body,fresh AS at, reports FROM (
        SELECT *, row_number() OVER (PARTITION BY device,entity ORDER BY fresh DESC,arrival DESC,${revision} DESC,seq DESC) AS rank FROM (
          SELECT *, count(*) FILTER (WHERE at>=?) OVER (PARTITION BY device,entity) AS reports,
            max(seq) OVER (PARTITION BY device,entity,fresh,${stream}) AS arrival
          FROM (SELECT *, ${observedAt} AS fresh FROM edge_report WHERE entity IS NOT NULL AND kind='report')))
        WHERE rank=1 ORDER BY fresh DESC,seq DESC LIMIT 12`).all(since ? Date.parse(since) : null) as unknown as (Report & {reports:number})[];
      const entities = latest.map(row => {
        const { data } = JSON.parse(row.body);
        const stale = Date.now()-row.at > 30*60_000;
        const value = data.state;
        const safe = !stale && row.entity !== "phone.notifications" &&
          (typeof value === "number" || typeof value === "boolean" || typeof value === "string" && value.length <= 80);
        return { node: row.device, entity: row.entity, at: stamp(row.at), ref: "mobile-edge:"+row.seq,
          source: row.entity?.startsWith("derived.") ? "derived" : "phone-report", stale,
          ...(since ? { reports:row.reports } : {}),
          ...(safe ? { state:value } : {}),
          ...(!stale && row.entity === liveEntity && Array.isArray(value) ? { state:liveCards(value) } : {}) };
      });
      return { at: stamp(Number(last)), state: {entities}, changes };
    },
  };
}
