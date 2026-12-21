import { fail as invariantFailure } from "node:assert/strict";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { PaRemoteService } from "./service.ts";
import { loadMobileDashboard, type MobileDashboardServices } from "./mobile-dashboard.ts";

export interface WebRoute {
  kind: "exact" | "prefix";
  path: string;
  handler(req: IncomingMessage, res: ServerResponse): void | Promise<void>;
}

const MAX_BODY = 32 * 1024;

function json(res: ServerResponse, status: number, body: unknown): void {
  res.statusCode = status;
  res.setHeader("content-type", "application/json; charset=utf-8");
  res.setHeader("cache-control", "no-store");
  res.setHeader("x-content-type-options", "nosniff");
  res.end(JSON.stringify(body));
}

async function readJson(req: IncomingMessage, limit = MAX_BODY): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req as AsyncIterable<Buffer>) {
    size += chunk.byteLength;
    if (size > limit) throw new Error("请求体过大");
    chunks.push(chunk);
  }
  if (size === 0) return {};
  const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  return parsed && typeof parsed === "object" && !Array.isArray(parsed)
    ? (parsed as Record<string, unknown>)
    : {};
}

export interface HttpRouteOptions {
  service: PaRemoteService;
  authenticate(req: IncomingMessage): 401 | 403 | undefined;
  mobileDashboard?(): MobileDashboardServices;
  mobileMemory?(): ((input: {
    action: string; id?: string; category?: string; query?: string; offset?: number;
    version?: string; text?: string; requestId?: string;
  }) => { status: number; data?: unknown }) | undefined;
  mobileIdentity?(): {
    read(): unknown;
    rename(name: string): Promise<void>;
    upload(bytes: Buffer): Promise<void>;
    avatar(): Promise<{ bytes: Buffer; mime: string } | undefined>;
  } | undefined;
  mobileSense?(device: string, input: Record<string, unknown>): Promise<number>;
  extension?(device:string, token:string, input:Record<string,unknown>): Promise<Record<string,unknown>>;
  edgeSync?(device: string, token: string, input: Record<string, unknown>): Promise<unknown>;
}

export function createHttpRoutes(options: HttpRouteOptions): WebRoute[] {
  const { service, authenticate } = options;
  const paired = (req: IncomingMessage) => {
    const device = req.headers["x-pa-remote-device"];
    const token = /^Bearer\s+(\S+)$/i.exec(req.headers.authorization ?? "")?.[1];
    return typeof device === "string" && token != null && service.authenticates(device, token);
  };

  const wrap = (
    allowedMethods: string[],
    handler: (req: IncomingMessage, res: ServerResponse) => Promise<void>,
    allowPaired = false,
  ): WebRoute["handler"] => async (req, res) => {
    const rejected = allowPaired && req.headers["x-pa-remote-device"] !== undefined
      ? (paired(req) ? undefined : 401)
      : authenticate(req);
    if (rejected !== undefined) {
      res.statusCode = rejected;
      res.end();
      return;
    }
    if (!allowedMethods.includes(req.method ?? "")) {
      res.setHeader("allow", allowedMethods.join(", "));
      return json(res, 405, { error: "method-not-allowed" });
    }
    try {
      await handler(req, res);
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      json(res, 400, { error: msg });
    }
  };

  return [
    {
      kind: "exact",
      path: "/pa-app/mobile/extension",
      handler: async (req,res)=>{
        if(!paired(req))return json(res,401,{});
        if(req.method!=="POST"||!options.extension)return json(res,404,{});
        try{
          const input=await readJson(req,32*1024);
          const token=(req.headers.authorization ?? invariantFailure("Expected req.headers.authorization")).replace(/^Bearer\s+/i,"");
          return json(res,200,await options.extension(req.headers["x-pa-remote-device"] as string,token,input));
        }catch{return json(res,400,{error:"bad-request"})}
      },
    },
    {
      kind:"exact",
      path: "/pa-app/mobile/edge/sync",
      handler: async (req, res) => {
        if (!paired(req)) return json(res, 401, {});
        if (req.method !== "POST") return json(res, 405, {});
        if (!options.edgeSync) return json(res, 503, {});
        let body: Record<string, unknown>;
        try { body = await readJson(req, 512 * 1024); }
        catch { return json(res, 400, { error: "invalid-batch" }); }
        if (body.v !== 1) return json(res, 400, { error: "unsupported-version" });
        try {
          const reply = await options.edgeSync(req.headers["x-pa-remote-device"] as string,
            (req.headers.authorization ?? invariantFailure("Expected req.headers.authorization")).replace(/^Bearer\s+/i, ""), body);
          return reply ? json(res, 200, reply) : json(res, 401, {});
        } catch {
          return json(res, 503, { error: "sync-unavailable" });
        }
      },
    },
    {
      kind: "exact",
      path: "/pa-app/mobile/browser",
      handler: async (req, res) => {
        if (!paired(req)) return json(res, 401, {});
        if (req.method !== "GET") return json(res, 405, {});
        const browser = options.mobileDashboard?.().browser;
        if (!browser) return json(res, 503, {});
        try {
          json(res, 200, await browser.status());
        } catch {
          json(res, 503, {});
        }
      },
    },
    {
      kind: "exact",
      path: "/pa-app/mobile/sense",
      handler: async (req, res) => {
        if (!paired(req)) return json(res, 401, {});
        if (req.method !== "POST") return json(res, 405, {});
        if (!options.mobileSense) return json(res, 503, {});
        try {
          return json(res, await options.mobileSense(req.headers["x-pa-remote-device"] as string, await readJson(req)), {});
        } catch {
          return json(res, 503, {});
        }
      },
    },
    {
      kind: "exact",
      path: "/pa-app/mobile/memory",
      handler: async (req, res) => {
        if (!paired(req)) return json(res, 401, { error: "unauthorized" });
        const memory = options.mobileMemory?.();
        if (!memory) return json(res, 503, { error: "memory-unavailable" });
        const query = new URL(req.url ?? "/", "http://localhost").searchParams;
        const action = query.get("action") ?? "summary";
        const method = ["edit","undo","correct","forget","add","amend","invalidate","exclude"].includes(action) ? "POST" : "GET";
        if (req.method !== method) return json(res, 405, { error: "method-not-allowed" });
        try {
          const body = method === "POST" ? await readJson(req) : {};
          const get = (key: string) => typeof body[key] === "string" ? body[key] as string : query.get(key) ?? undefined;
          const offset = Number(query.get("offset") ?? 0);
          const answer = memory({ action, id: get("id"), category: get("category"), query: get("query"),
            offset: Number.isSafeInteger(offset) && offset >= 0 ? offset : 0,
            version: get("version"), text: get("text"), requestId: get("requestId") });
          json(res, answer.status, answer.data ?? {});
        } catch {
          if (!res.headersSent) json(res, 400, { error: "memory-request-failed" });
        }
      },
    },
    {
      kind: "exact",
      path: "/pa-app/mobile/identity",
      handler: async (req, res) => {
        if (!paired(req)) return json(res, 401, { error: "unauthorized" });
        const identity = options.mobileIdentity?.();
        if (!identity) return json(res, 503, { error: "identity-unavailable" });
        try {
          if (req.method === "POST") {
            const body = await readJson(req);
            const name = typeof body.name === "string" ? body.name.trim() : "";
            if (!name || name.length > 40) return json(res, 400, { error: "invalid-name" });
            await identity.rename(name);
          } else if (req.method !== "GET") {
            return json(res, 405, { error: "method-not-allowed" });
          }
          json(res, 200, identity.read());
        } catch {
          json(res, 400, { error: "identity-request-failed" });
        }
      },
    },
    {
      kind: "exact",
      path: "/pa-app/mobile/avatar",
      handler: async (req, res) => {
        if (!paired(req)) return json(res, 401, { error: "unauthorized" });
        const identity = options.mobileIdentity?.();
        if (!identity) return json(res, 503, { error: "identity-unavailable" });
        if (req.method === "GET") {
          const image = await identity.avatar();
          if (!image) return json(res, 404, {});
          res.setHeader("content-type", image.mime);
          res.setHeader("cache-control", "no-store");
          res.end(image.bytes);
          return;
        }
        if (req.method !== "POST") return json(res, 405, { error: "method-not-allowed" });
        try {
          let size = 0;
          const chunks: Buffer[] = [];
          for await (const chunk of req as AsyncIterable<Buffer>) {
            size += chunk.length;
            if (size > 2 * 1024 * 1024) return json(res, 413, {});
            chunks.push(chunk);
          }
          await identity.upload(Buffer.concat(chunks));
          json(res, 200, identity.read());
        } catch {
          json(res, 400, { error: "invalid-avatar" });
        }
      },
    },
    {
      kind: "exact",
      path: "/pa-app/mobile/dashboard",
      handler: async (req, res) => {
        if (!paired(req)) {
          return json(res, 401, { error: "unauthorized" });
        }
        if (req.method !== "GET") {
          res.setHeader("allow", "GET");
          return json(res, 405, { error: "method-not-allowed" });
        }
        json(res, 200, await loadMobileDashboard(options.mobileDashboard?.() ?? {}));
      },
    },
    {
      kind: "exact",
      path: "/pa-remote/status",
      handler: wrap(["GET"], async (_req, res) => {
        json(res, 200, { ...await service.status(), config: service.configSnapshot() });
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/config",
      handler: wrap(["GET", "POST"], async (req, res) => {
        if (req.method === "GET") {
          return json(res, 200, service.configSnapshot());
        }
        const body = await readJson(req);
        const result = await service.updateConfig({
          lanListen: typeof body.lanListen === "string" ? body.lanListen : undefined,
          relayUrl: typeof body.relayUrl === "string" ? body.relayUrl : undefined,
          relayAccessToken: typeof body.relayAccessToken === "string" ? body.relayAccessToken : undefined,
          clearRelayAccessToken: body.clearRelayAccessToken === true,
          pairTtlMs: typeof body.pairTtlMs === "number" ? body.pairTtlMs : undefined,
        });
        json(res, 200, result);
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/pair",
      handler: wrap(["POST"], async (req, res) => {
        const body = await readJson(req);
        const lanUrl = typeof body.lanUrl === "string" ? body.lanUrl : undefined;
        json(res, 200, await service.createPairSession({ lanUrl }));
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/devices",
      handler: wrap(["GET"], async (_req, res) => {
        const status = await service.status();
        json(res, 200, { devices: status.devices, onlineDevices: status.onlineDevices });
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/devices/revoke",
      handler: wrap(["POST"], async (req, res) => {
        const body = await readJson(req);
        if (typeof body.deviceId !== "string" || !body.deviceId.trim()) {
          return json(res, 400, { error: "缺少 deviceId" });
        }
        const result = await service.revokeDevice(body.deviceId.trim());
        json(res, 200, result);
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/browser/lease",
      handler: wrap(["POST", "DELETE"], async (req, res) => {
        const body = await readJson(req);
        const pairedDevice = req.headers["x-pa-remote-device"];
        const session = req.headers["x-pa-remote-session"];
        if (typeof pairedDevice === "string" && (typeof session !== "string" || !session)) {
          return json(res, 401, {});
        }
        if (req.method === "POST") {
          const { deviceId, taskId, windowId, leaseToken } = body;
          if (typeof deviceId !== "string" || typeof taskId !== "string" || typeof windowId !== "string" || typeof leaseToken !== "string") {
            return json(res, 400, { error: "需要 deviceId、taskId、windowId、leaseToken" });
          }
          if (typeof pairedDevice === "string" && typeof session === "string") {
            if (deviceId !== pairedDevice) return json(res, 403, { granted: false });
            const result = await service.grantMobileBrowserLease({ deviceId, taskId, windowId, leaseToken }, session);
            return json(res, result.granted ? 200 : 409, result);
          }
          return json(res, 200, await service.grantBrowserLease({ deviceId, taskId, windowId, leaseToken }));
        }
        if (typeof pairedDevice === "string" && typeof session === "string") {
          const revoked = typeof body.leaseToken === "string" &&
            await service.revokeMobileBrowserLease(pairedDevice, session, body.leaseToken);
          return json(res, 200, { revoked });
        }
        return json(res, 200, await service.revokeBrowserLease({
          leaseToken: typeof body.leaseToken === "string" ? body.leaseToken : undefined,
          taskId: typeof body.taskId === "string" ? body.taskId : undefined,
          reason: typeof body.reason === "string" ? body.reason : "manual-revoke",
        }));
      }, true),
    },
    {
      kind: "exact",
      path: "/pa-remote/rtc/offer",
      handler: wrap(["POST"], async (req, res) => {
        const body = await readJson(req);
        if (typeof body.sdp !== "string" || !body.sdp.trim()) {
          return json(res, 400, { error: "缺少 SDP offer" });
        }
        const kind = body.kind === "browser" || body.kind === "voice" || body.kind === "probe" ? body.kind : "probe";
        const answer = await service.rtcOffer({
          sessionId: typeof body.sessionId === "string" ? body.sessionId : undefined,
          deviceId: typeof body.deviceId === "string" ? body.deviceId : "web-desktop",
          kind,
          sdp: body.sdp,
          taskId: typeof body.taskId === "string" ? body.taskId : undefined,
          windowId: typeof body.windowId === "string" ? body.windowId : undefined,
          resumeToken: typeof body.resumeToken === "string" ? body.resumeToken : undefined,
        });
        json(res, 200, answer);
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/rtc/ice",
      handler: wrap(["POST"], async (req, res) => {
        const body = await readJson(req);
        if (typeof body.sessionId !== "string" || typeof body.candidate !== "string") {
          return json(res, 400, { error: "缺少 sessionId 或 candidate" });
        }
        json(res, 200, await service.rtcIce({
          sessionId: body.sessionId,
          candidate: body.candidate,
          sdpMid: typeof body.sdpMid === "string" ? body.sdpMid : undefined,
          sdpMLineIndex: typeof body.sdpMLineIndex === "number" ? body.sdpMLineIndex : undefined,
        }));
      }),
    },
    {
      kind: "exact",
      path: "/pa-remote/rtc/session",
      handler: wrap(["DELETE"], async (req, res) => {
        const body = await readJson(req);
        if (typeof body.sessionId !== "string" || !body.sessionId.trim()) {
          return json(res, 400, { error: "缺少 sessionId" });
        }
        json(res, 200, await service.rtcClose(body.sessionId.trim()));
      }),
    },
  ];
}
