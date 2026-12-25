import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempDisposableSync } from "node:fs";
import type { IncomingMessage, ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { test, type TestContext } from "node:test";
import { resolveConfig } from "../src/core/config.ts";
import { createEdge } from "../src/core/edge.ts";
import type { EdgeSink } from "../src/core/edge-source.ts";
import { createHttpRoutes, type HttpRouteOptions } from "../src/core/http.ts";
import { UnifiedPairStore } from "../src/core/pair-store.ts";

type Event = Parameters<EdgeSink["event"]>[0];
type Phase = "posted" | "updated" | "removed";
const token = "synthetic-token";
const hash = (value: string) => createHash("sha256").update(value).digest("hex");

function setup(t: TestContext) {
  const tmp = mkdtempDisposableSync(join(tmpdir(), "pa-edge-test-"));
  const config = resolveConfig({ dataDir: tmp.path });
  const pairs = new UnifiedPairStore(config.appStateDir, config.gatewayStateDir);
  const db = pairs.openAppDb();
  const pair = (id = "phone", secret = token) =>
    db.prepare("INSERT INTO device (id,name,platform,tokenHash,created) VALUES (?,?,?,?,?)")
      .run(id, "模拟手机", "android", hash(secret), Date.now());
  pair();
  let edge = createEdge(config);
  t.after(() => { edge.close(); db.close(); tmp.remove(); });
  const events: Event[] = [];
  const attach = (event: EdgeSink["event"] = async e => { events.push(e); }) => edge.source.start({ state() {}, event });
  attach();
  return {
    db, pairs, events, attach, pair,
    get edge() { return edge; },
    restart() { edge.close(); edge = createEdge(config); attach(); },
    sync: (reports: object[], device = "phone", secret = token) => edge.sync(device, secret, { v: 1, reports }),
    stored: () => Number(db.prepare("SELECT count(*) AS n FROM edge_report").get()?.n),
    transfers: () => db.prepare("SELECT id,state FROM edge_transfer ORDER BY rowid").all().map(r => [r.id, r.state]),
  };
}

const base = Date.now() - 60_000;
/** The payload Android builds when sense.report omits data. Each delivery has its own outbox id. */
function notice(id: string, revision: number, phase: Phase, text = "付款 12.50 元", extra: { instance?: string; key?: string; title?: string; at?: number } = {}) {
  const { instance = "first", key = "0|bank|1", title = "模拟银行", at = base + revision * 1000 } = extra;
  return { id, kind: "report", at: at + 500, data: {
    entity: "phone.notifications", source: "android", event: "notification." + phase, at, instance, revision,
    state: { key, app: "org.example.bank", title, text, at },
  } };
}
const revisions = (events: Event[]) => events.map(e => e.data.revision);

test("a lost reply, a second rule and a host restart never forward one notification twice", async t => {
  const h = setup(t);
  const first = notice("a", 1, "posted");
  assert.deepEqual((await h.sync([first]))?.ackReports, ["a"]);
  assert.deepEqual((await h.sync([first]))?.ackReports, ["a"], "a retry must still be acknowledged");
  // Another local rule reports the same listener event, alone and inside one batch.
  assert.deepEqual((await h.sync([{ ...first, id: "b" }]))?.ackReports, ["b"]);
  assert.deepEqual((await h.sync([notice("c", 2, "updated"), notice("d", 2, "updated")]))?.ackReports, ["c", "d"]);
  h.restart();
  assert.deepEqual((await h.sync([first, notice("e", 2, "updated")]))?.ackReports, ["a", "e"]);
  assert.deepEqual(revisions(h.events), [1, 2]);
  assert.equal(h.stored(), 2);
  assert.equal(new Set(h.events.map(e => e.id)).size, 2);
  assert.deepEqual(h.transfers(), [["a", "forwarded"], ["b", "duplicate"], ["c", "forwarded"], ["d", "duplicate"], ["e", "duplicate"]]);
});

test("equal text, a new posting and a second phone remain separate notifications", async t => {
  const h = setup(t);
  h.pair("tablet", "tablet-token");
  await h.sync([notice("a", 1, "posted"), notice("b", 1, "posted", undefined, { instance: "second" })]);
  await h.sync([notice("a", 1, "posted")], "tablet", "tablet-token");
  assert.equal(h.stored(), 3);
  assert.deepEqual(h.events.map(e => [e.data.node, e.data.instance]), [["phone", "first"], ["phone", "second"], ["tablet", "first"]]);
  assert.equal(new Set(h.events.map(e => e.id)).size, 3);
});

test("a report is acknowledged only after Sense accepts it, and keeps its event id on retry", async t => {
  const h = setup(t);
  const batch = [notice("a", 1, "posted"), notice("b", 2, "updated")];
  h.edge.source.stop();
  assert.deepEqual((await h.sync(batch))?.ackReports, [], "no Sense connection");
  const attempts: string[] = [];
  h.attach(async e => {
    attempts.push(e.id);
    if (attempts.length === 2) throw Error("queue unavailable");
  });
  await assert.rejects(h.sync(batch), /queue unavailable/);
  assert.deepEqual((await h.sync(batch))?.ackReports, ["a", "b"]);
  assert.equal(attempts.length, 3, "the accepted first report is not sent again");
  assert.equal(attempts[1], attempts[2]);
  assert.equal(h.stored(), 2);
});

test("late revisions stay readable in listener order and a stale update never becomes current", async t => {
  const h = setup(t);
  for (const report of [notice("d", 4, "removed", "已更正为 21.50 元"), notice("b", 2, "updated", "付款 125.00 元"),
    notice("c", 3, "updated", "已更正为 21.50 元"), notice("a", 1, "posted")]) await h.sync([report]);
  assert.deepEqual(revisions(h.events), [4, 2, 3, 1]);
  assert.deepEqual(h.events.map(e => Date.parse(e.at)), [4, 2, 3, 1].map(n => base + n * 1000), "events carry the listener time");
  const ref = (revision: number) => h.events.find(e => e.data.revision === revision)?.refs[0] ?? assert.fail("missing event");
  const around = h.edge.source.read(ref(2), 5).map(i => JSON.parse(i.text).revision);
  assert.deepEqual(around, [2, 1, 3, 4], "target first, then neighbours by revision");
  const current = h.edge.source.observe();
  assert.equal(current?.state.entities[0].ref, ref(4));
  assert.doesNotMatch(JSON.stringify(current), /付款|更正|模拟银行/, "notification text stays out of the recurring summary");
  assert.deepEqual(h.edge.source.search("元", {}, 10).map(i => JSON.parse(i.text).revision), [4, 3, 2, 1]);
});

test("samples from the same millisecond resolve by revision within a posting, then by arrival", async t => {
  const h = setup(t);
  const current = () => {
    const ref = h.edge.source.observe()?.state.entities[0].ref ?? assert.fail("missing entity");
    const { instance, revision } = JSON.parse(h.edge.source.read(ref)[0].text);
    return [instance, revision];
  };
  await h.sync([notice("c", 3, "updated", "三", { at: base })]);
  await h.sync([notice("a", 1, "posted", "一", { at: base }), notice("b", 2, "updated", "二", { at: base })]);
  assert.deepEqual(current(), ["first", 3], "late older revisions do not replace the newest");
  await h.sync([notice("d", 1, "posted", "新的一条", { at: base, instance: "second" })]);
  assert.deepEqual(current(), ["second", 1], "revisions of different postings are not comparable");
  await h.sync([notice("e", 1, "posted", "更早", { at: base - 1, instance: "third" })]);
  assert.deepEqual(current(), ["second", 1]);
});

test("neighbours stop at removal, a reused key and a different conversation", async t => {
  const h = setup(t);
  await h.sync([
    notice("a", 1, "posted"), notice("b", 2, "removed"),
    notice("c", 1, "posted", "另一笔", { instance: "second", at: base + 3000 }),
    notice("d", 2, "updated", "别人的消息", { instance: "second", title: "另一个会话", at: base + 4000 }),
  ]);
  const read = (n: number) => h.edge.source.read(h.events[n].refs[0], 5).map(i => JSON.parse(i.text)).map(d => [d.instance, d.revision]);
  assert.deepEqual(read(0), [["first", 1], ["first", 2]]);
  assert.deepEqual(read(1), [["first", 2], ["first", 1]]);
  assert.deepEqual(read(2), [["second", 1]]);
});

test("expired and future samples are dropped with an acknowledgement, using the listener clock", async t => {
  const h = setup(t);
  const now = Date.now(), day = 86_400_000;
  const old = { ...notice("old", 1, "posted", "过期", { at: now - day - 60_000 }), at: now };
  const future = { ...notice("future", 1, "posted", "未来", { instance: "x", at: now + 3_600_000 }), at: now };
  assert.deepEqual((await h.sync([old, future]))?.ackReports, ["old", "future"]);
  assert.equal(h.stored(), 0);
  assert.equal(h.events.length, 0);
  assert.deepEqual(h.transfers(), [["old", "rejected"], ["future", "rejected"]]);
});

for (const how of ["revoked", "token rotated"] as const) {
  test("unpairing clears notifications and rejects the old phone: " + how, async t => {
    const h = setup(t);
    h.pair("tablet", "tablet-token");
    await h.sync([notice("a", 1, "posted")]);
    await h.sync([notice("a", 1, "posted", "另一台")], "tablet", "tablet-token");
    const [mine, other] = h.events;
    h.edge.source.stop();
    await h.sync([notice("b", 2, "updated", "未送达的正文")]);
    h.attach();
    if (how === "revoked") assert.equal(await h.pairs.revokeDevice("phone"), true);
    else h.db.prepare("UPDATE device SET tokenHash=? WHERE id='phone'").run(hash("new-token"));
    assert.equal(await h.sync([notice("b", 2, "updated", "未送达的正文"), notice("c", 3, "updated")]), undefined);
    assert.equal(h.events.length, 2, "nothing from the old pairing is forwarded");
    assert.deepEqual(h.edge.source.read(mine.refs[0]), []);
    assert.deepEqual(h.edge.source.search("未送达", {}, 10), []);
    assert.equal(h.edge.source.read(other.refs[0]).length, 1, "another phone is untouched");
    assert.deepEqual(h.transfers(), [["a", "forwarded"]]);
    // A new pairing is a new generation. Neither ids nor references may collide with the old one.
    if (how === "revoked") h.pair("phone", "new-token");
    assert.deepEqual((await h.sync([notice("a", 1, "posted")], "phone", "new-token"))?.ackReports, ["a"]);
    assert.notEqual(h.events[2].id, mine.id);
    assert.notEqual(h.events[2].refs[0], mine.refs[0]);
    assert.deepEqual(h.edge.source.read(mine.refs[0]), []);
  });
}

test("revocation during delivery stops the rest of the batch and withholds the reply", async t => {
  const h = setup(t);
  const seen: unknown[] = [];
  h.attach(async e => {
    seen.push(e.data.revision);
    await h.pairs.revokeDevice("phone");
  });
  assert.equal(await h.sync([notice("a", 1, "posted"), notice("b", 2, "updated")]), undefined);
  assert.deepEqual(seen, [1]);
  assert.equal(h.stored(), 0);
});

test("the sync route checks the pairing before the batch and asks for a retry when Sense fails", async t => {
  const h = setup(t);
  const service = { authenticates: (id: string, secret: string) => h.pairs.authenticates(id, secret) };
  const route = createHttpRoutes({ service, authenticate: () => undefined, edgeSync: h.edge.sync } as unknown as HttpRouteOptions)
    .find(r => r.path === "/pa-app/mobile/edge/sync") ?? assert.fail("missing route");
  async function post(body: unknown, secret = token) {
    const req = Object.assign(Readable.from([Buffer.from(JSON.stringify(body))]), {
      method: "POST", headers: { "x-pa-remote-device": "phone", authorization: "Bearer " + secret } }) as unknown as IncomingMessage;
    let text = "";
    const res = { statusCode: 200, setHeader() {}, writeHead(code: number) { this.statusCode = code; return this; },
      end(chunk?: unknown) { text += chunk ?? ""; } };
    await route.handler(req, res as unknown as ServerResponse);
    return { status: res.statusCode, body: text ? JSON.parse(text) : undefined };
  }
  const batch = { v: 1, reports: [notice("a", 1, "posted")] };
  assert.equal((await post(batch, "wrong")).status, 401);
  assert.equal((await post({ ...batch, v: 2 })).status, 400);
  h.attach(async () => { throw Error("queue unavailable"); });
  assert.equal((await post(batch)).status, 503);
  h.attach();
  const reply = await post(batch);
  assert.equal(reply.status, 200);
  assert.deepEqual(reply.body.ackReports, ["a"]);
  await h.pairs.revokeDevice("phone");
  assert.equal((await post(batch)).status, 401);
  assert.equal(h.events.length, 1);
});

const trip = (id: string, at: number, cards: object[], extra: object = {}) =>
  ({ id, kind: "report", at, data: { entity: "phone.live_activities", at, state: cards, attributes: {}, ...extra } });
const ride = (status: string) => ({ key: "0|org.example.ride|1", app: "org.example.ride", at: base, source: "miui.focus",
  business: "taxi", lines: ["模拟打车", status, "京A·T0000"], fields: { "baseInfo.title": status } });
type Live = { status: string; node?: string; last?: { ref: string; stale: boolean; state: { lines: string[] }[] } };

test("the current trip is in the recurring summary, and an ended trip is empty", async t => {
  const h = setup(t);
  await h.sync([trip("a", base, [ride("司机正在赶来")]), trip("b", base + 20_000, [ride("司机已到达")])]);
  const [entity] = h.edge.source.observe()?.state.entities ?? [];
  assert.deepEqual(entity.state, [{ app: "org.example.ride", business: "taxi", text: "模拟打车 · 司机已到达 · 京A·T0000" }]);
  assert.equal(JSON.parse(h.edge.source.read(entity.ref)[0].text).state[0].fields["baseInfo.title"], "司机已到达");
  await h.sync([trip("c", base + 40_000, [])]);
  assert.deepEqual(h.edge.source.observe()?.state.entities[0].state, []);
  assert.equal(h.stored(), 3, "earlier stages of the trip stay searchable");
});

test("a renewed trip advances its clock, and an old one leaves the summary", async t => {
  const h = setup(t);
  const old = Date.now() - 40 * 60_000;
  await h.sync([trip("a", old, [ride("行程中")])]);
  assert.equal(h.edge.source.observe()?.state.entities[0].state, undefined, "stale text is not shown as current");
  await h.sync([trip("b", base, [ride("行程中")], { freshnessOnly: true })]);
  assert.equal(h.stored(), 1);
  assert.deepEqual(h.edge.source.observe()?.state.entities[0].state,
    [{ app: "org.example.ride", business: "taxi", text: "模拟打车 · 行程中 · 京A·T0000" }]);
});

test("asking an unreachable phone about a trip returns its last report, never as completed", async t => {
  const h = setup(t);
  h.pair("other", "other-token");
  await h.sync([trip("a", base, [ride("司机已到达")])]);
  await h.sync([], "other", "other-token");
  h.db.prepare("UPDATE edge_node SET seen=?").run(Date.now() - 600_000);
  const ask = (node: string, entity = "phone.live_activities") =>
    h.edge.invoke("observe", { node, action: "read", entity }) as Promise<Live>;
  const reply = await ask("phone");
  assert.equal(reply.status, "pending");
  assert.equal(reply.last?.stale, false);
  assert.deepEqual(reply.last?.state[0].lines, ["模拟打车", "司机已到达", "京A·T0000"]);
  assert.equal((await ask("other")).last, undefined, "another phone's trip is not borrowed");
  assert.equal((await ask("phone", "phone.battery")).last, undefined);
});
