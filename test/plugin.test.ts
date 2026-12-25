import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { DatabaseSync } from "node:sqlite";
import { createHttpRoutes, PaRemoteService, qrSvg, resolveConfig } from "../src/core/index.ts";
import { createMobileSense } from "../src/core/mobile-sense.ts";

test("mobile sources forward only their allowed fields to pa-sense", async () => {
  const events: unknown[] = [];
  const sense = createMobileSense(() => gateway);
  const gateway = {
    register(connector: Parameters<import("../src/core/mobile-sense.ts").MobileSenseGateway["register"]>[0]) {
      connector.start({ state() {}, async event(event) { events.push(event); } });
      return async () => connector.stop();
    },
  };
  const at = Date.now();
  assert.equal(await sense.publish("device", { source: "steps", id: "sample", at, value: 5 }), 400);
  assert.equal(await sense.publish("device", { source: "location", id: "sample", at,
    latitude: 31.2284, longitude: 121.4712, text: "drop me" }), 200);
  assert.deepEqual(events, [{
    id: "device-sample", kind: "mobile.sample", at: new Date(at).toISOString(),
    summary: "手机位置已同步", refs: [], data: { latitude: 31.23, longitude: 121.47 },
  }]);
  await sense.clear();
});

test("qrSvg generates valid self-contained SVG QR code for pa-remote://pair URI", () => {
  const uri = "pa-remote://pair?v=1&code=ABCD2345&pk=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&fp=0123456789abcdef&lan=https%3A%2F%2F192.168.1.10%3A8790";
  const svg = qrSvg(uri);
  assert.match(svg, /^<svg xmlns="http:\/\/www\.w3\.org\/2000\/svg" viewBox="0 0 \d+ \d+"/);
  assert.ok(svg.includes('<path fill="#15161E" d="M'));
});

test("PaRemoteService launches real Rust sidecar, serves desktop pairing QR + lease + revoke", async () => {
  const dir = await mkdtemp(join(tmpdir(), "pa-remote-test-"));
  const service = new PaRemoteService({
    config: resolveConfig({
      dataDir: dir,
      lanListen: "127.0.0.1:0",
      dshUpstream: "http://127.0.0.1:8765",
    }),
  });

  const settingChanges: Record<string, unknown>[] = [];
  let stops = 0;
  const routes = createHttpRoutes({
    service,
    authenticate: req => (req.headers["x-test-auth"] === "ok" ? undefined : 401),
    mobileSettings: () => ({
      read: async () => ({ dailyNotifyCap: settingChanges.length ? 2 : 5 }),
      write: async change => change.dailyNotifyCap === 2 ? void settingChanges.push(change) : "invalid-change",
    }),
    mobileControl: () => ({ stop: async () => ({ stopped: true, stops: ++stops }) }),
    mobileDashboard: () => ({
      agentmsg: {
        openCards: () => [{ id: "card-1", goal: "复核日程", status: "已确认", next: "", waiting: "", updatedAt: new Date().toISOString() }],
        closedCards: () => [],
        recentActivity: () => [{ id: "act-1", at: Date.now(), title: "日程已确认", source: "calendar", cardId: "card-1" }],
      },
      sense: { list: async () => { throw new Error("unavailable"); } },
    }),
  });

  const httpSrv = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const pathname = new URL(req.url ?? "/", "http://local").pathname;
    const matched = routes.find(r => r.path === pathname);
    if (!matched) {
      res.statusCode = 404;
      res.end();
      return;
    }
    await matched.handler(req, res);
  });

  try {
    await service.start();
    await new Promise<void>(resolve => httpSrv.listen(0, "127.0.0.1", resolve));
    const port = (httpSrv.address() as { port: number }).port;
    const base = `http://127.0.0.1:${port}`;

    // 1. Auth guard blocks unauthenticated requests
    const unauth = await fetch(`${base}/pa-remote/status`);
    assert.equal(unauth.status, 401);

    // 2. GET /pa-remote/status reflects live Rust sidecar identity
    const statusRes = await fetch(`${base}/pa-remote/status`, { headers: { "x-test-auth": "ok" } });
    assert.equal(statusRes.status, 200);
    const status = await statusRes.json() as Record<string, unknown>;
    assert.equal(status.running, true);
    assert.equal(status.sidecarReady, true);
    assert.equal(typeof status.publicKey, "string");
    assert.ok((status.publicKey as string).length >= 40);
    assert.equal(typeof status.certFingerprint, "string");
    assert.equal((status.certFingerprint as string).length, 64);

    // 3. POST /pa-remote/pair creates 8-char code in shared app.sqlite + pa-remote://pair QR SVG
    const pairRes = await fetch(`${base}/pa-remote/pair`, {
      method: "POST",
      headers: { "x-test-auth": "ok", "content-type": "application/json" },
      body: JSON.stringify({}),
    });
    assert.equal(pairRes.status, 200);
    const pair = await pairRes.json() as Record<string, unknown>;
    assert.match(pair.code as string, /^[23456789ABCDEFGHJKLMNPQRSTUVWXYZ]{8}$/);
    assert.ok((pair.pairUrl as string).startsWith("pa-remote://pair?"));
    assert.ok((pair.pairUrl as string).includes(`code=${pair.code}`));
    assert.ok((pair.qrSvg as string).startsWith("<svg "));

    // Verify shared app.sqlite actually contains the code so pa-imgateway-app can redeem it!
    const db = new DatabaseSync(join(dir, "pa-imgateway", "app", "app.sqlite"));
    try {
      const row = db.prepare("SELECT code, consumed FROM pair WHERE code=?").get(pair.code as string) as { code: string; consumed: number } | undefined;
      assert.equal(row?.code, pair.code);
      assert.equal(row?.consumed, 0);

      // Insert a synthetic paired device to test revoke
      db.prepare("INSERT INTO device (id,name,platform,tokenHash,created) VALUES (?,?,?,?,?)")
        .run("dev-revoke-1", "Test Pixel", "android", createHash("sha256").update("fixture").digest("hex"), Date.now());
    } finally {
      db.close();
    }

    const dashboardUrl = `${base}/pa-app/mobile/dashboard`;
    const dashboardHeaders = { "x-pa-remote-device": "dev-revoke-1", authorization: "Bearer fixture" };
    assert.equal((await fetch(dashboardUrl, {
      headers: { ...dashboardHeaders, "x-pa-remote-device": "different-device" },
    })).status, 401);
    const dashboardResponse = await fetch(dashboardUrl, { headers: dashboardHeaders });
    assert.equal(dashboardResponse.status, 200);
    const dashboard = await dashboardResponse.json() as {
      cards: { id: string }[]; activity: { cardId: string }[]; sources: unknown;
    };
    assert.equal(dashboard.cards[0]?.id, dashboard.activity[0]?.cardId);
    assert.equal(dashboard.sources, null);

    // Settings need the pairing token, a page login is not enough
    const settingsUrl = `${base}/pa-app/mobile/settings`;
    const change = (body: unknown, headers: Record<string, string> = dashboardHeaders) =>
      fetch(settingsUrl, { method: "POST", headers, body: JSON.stringify(body) });
    assert.equal((await change({ dailyNotifyCap: 2 }, { "x-test-auth": "ok" })).status, 401);
    assert.deepEqual(await (await fetch(settingsUrl, { headers: dashboardHeaders })).json(), { dailyNotifyCap: 5 });
    const refused = await change({ externalMail: false });
    assert.deepEqual([refused.status, await refused.json()], [400, { error: "invalid-change" }]);
    assert.deepEqual(await (await change({ dailyNotifyCap: 2 })).json(), { dailyNotifyCap: 2 });
    assert.deepEqual(settingChanges, [{ dailyNotifyCap: 2 }]);

    // Stopping her needs the pairing token too, and never happens on a read
    const stop = (method: string, headers: Record<string, string> = dashboardHeaders) =>
      fetch(`${base}/pa-app/mobile/stop`, { method, headers });
    assert.equal((await stop("POST", { "x-test-auth": "ok" })).status, 401);
    assert.equal((await stop("GET")).status, 405);
    assert.equal(stops, 0);
    assert.deepEqual(await (await stop("POST")).json(), { stopped: true, stops: 1 });

    // 4. Grant browser lease via HTTP -> IPC -> Rust sidecar
    const leaseRes = await fetch(`${base}/pa-remote/browser/lease`, {
      method: "POST",
      headers: { "x-test-auth": "ok", "content-type": "application/json" },
      body: JSON.stringify({
        deviceId: "dev-revoke-1",
        taskId: "task-1",
        windowId: "win-1",
        leaseToken: "lease-tok-1",
      }),
    });
    assert.equal(leaseRes.status, 200);
    const leaseJson = await leaseRes.json() as { granted: boolean };
    assert.equal(leaseJson.granted, true);

    // 5. Revoke device -> deletes from app.sqlite AND notifies Rust sidecar to revoke lease!
    const revRes = await fetch(`${base}/pa-remote/devices/revoke`, {
      method: "POST",
      headers: { "x-test-auth": "ok", "content-type": "application/json" },
      body: JSON.stringify({ deviceId: "dev-revoke-1" }),
    });
    assert.equal(revRes.status, 200);
    const revJson = await revRes.json() as { removed: boolean };
    assert.equal(revJson.removed, true);
    assert.equal((await fetch(dashboardUrl, { headers: dashboardHeaders })).status, 401);
    assert.equal((await change({ dailyNotifyCap: 2 })).status, 401);

    const statusAfter = await (await fetch(`${base}/pa-remote/status`, { headers: { "x-test-auth": "ok" } })).json() as { activeLeases: unknown[]; devices: unknown[] };
    assert.equal(statusAfter.activeLeases.length, 0);
    assert.equal(statusAfter.devices.length, 0);

    // 6. POST /pa-remote/config persists 0600 config.json, hides secret, and hot-restarts sidecar!
    const cfgRes = await fetch(`${base}/pa-remote/config`, {
      method: "POST",
      headers: { "x-test-auth": "ok", "content-type": "application/json" },
      body: JSON.stringify({
        relayUrl: "https://relay.example.com/",
        relayAccessToken: "top-secret-token-xyz",
        pairTtlMs: 600_000,
      }),
    });
    assert.equal(cfgRes.status, 200);
    const cfgBody = await cfgRes.json() as { restarted: boolean; config: { relayUrl: string; hasRelayAccessToken: boolean; pairTtlMs: number } & Record<string, unknown> };
    assert.equal(cfgBody.restarted, true);
    assert.equal(cfgBody.config.relayUrl, "https://relay.example.com");
    assert.equal(cfgBody.config.hasRelayAccessToken, true);
    assert.equal(cfgBody.config.relayAccessToken, undefined);
    assert.equal(cfgBody.config.pairTtlMs, 600_000);
  } finally {
    httpSrv.close();
    await service.stop();
    await rm(dir, { recursive: true, force: true });
  }
});
