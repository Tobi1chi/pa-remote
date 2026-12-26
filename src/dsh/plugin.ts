import type { IncomingMessage } from "node:http";
import type { Context } from "@deepseek-ai/cordis";
import Schema from "@deepseek-ai/schemastery";
import { createHttpRoutes, PaRemoteService, resolveConfig, type PaRemoteConfig, type WebRoute } from "../core/index.ts";
import type { HttpRouteOptions } from "../core/http.ts";
import { createMobileSense, type MobileSenseGateway } from "../core/mobile-sense.ts";
import type { MobileDashboardServices } from "../core/mobile-dashboard.ts";
import { createExtensions } from "../core/extensions.ts";
import { createEdge } from "../core/edge.ts";
import { installPhoneRules } from "./skill.ts";

interface WebServerLike {
  register(route: WebRoute): () => void;
}

interface ConnectionLike {
  requestRejection(req: IncomingMessage): 401 | 403 | undefined;
}

declare module "@deepseek-ai/cordis" {
  interface Context {
    paRemote: PaRemoteService;
    paHubExtensions: Pick<ReturnType<typeof createExtensions>,"call"|"register">;
  }
}

export const name = "pa-remote";
export const inject = ["webServer", "connection"];

export type Config = PaRemoteConfig;
export const Config = Schema.object({
  dataDir: Schema.string().description("PA 数据根目录（默认读取 PA_DATA_DIR 或 ~/.dsh/pa）"),
  dshUpstream: Schema.string().description("本地 DSH 网页回环地址，如 http://127.0.0.1:8765"),
  voiceUpstream: Schema.string().description("本地 pa-voice 回环 WS 地址，如 ws://127.0.0.1:8787/ws"),
  lanListen: Schema.string().description("局域网加密边缘监听地址，默认 :8790"),
  plainLan: Schema.boolean().description("仅用于本地测试：关闭局域网自签 TLS"),
  relayUrl: Schema.string().description("加密控制通道的引导与恢复基址（如 Cloudflare Worker 自定义域名）"),
  relayAccessToken: Schema.string().description("云端中继防刷访问令牌（与主机端 E2EE 密钥隔离）"),
  sidecarBin: Schema.string().description("Rust sidecar 二进制路径，默认使用插件内置 bin/pa-remote-sidecar"),
});

export async function apply(ctx: Context, config: Config = {}): Promise<void> {
  const logger = ctx.logger(name);
  const resolved = resolveConfig(config);
  const webServer = Reflect.get(ctx, "webServer") as WebServerLike;
  const connection = Reflect.get(ctx, "connection") as ConnectionLike;

  const service = new PaRemoteService({
    config: resolved,
    logger,
    revokeAppAdapter: async (deviceId: string) => {
      const gateway = ctx.get("paImGateway") as { adapter?(id: string): { revoke?(id: string): Promise<boolean> } | undefined } | undefined;
      const appAdapter = gateway?.adapter?.("app");
      if (appAdapter?.revoke) return appAdapter.revoke(deviceId);
      return false;
    },
  });

  await installPhoneRules(ctx);
  await service.start();
  ctx.provide("paRemote", service);
  const signals = createMobileSense(() => ctx.get("paSense") as MobileSenseGateway | undefined);
  const edge = createEdge(resolved);
  const extensions=createExtensions(edge);
  ctx.provide("paHubExtensions",{call:extensions.call,register:extensions.register});
  ctx.provide("paMobileEdge", { invoke: edge.invoke });
  ctx.inject(["paSense"], child => {
    const gateway = child.get("paSense") as { register(source: typeof edge.source): () => Promise<void> };
    child.effect(() => gateway.register(edge.source));
  });

  ctx.effect(() => {
    const disposers = createHttpRoutes({
      service,
      authenticate: req => connection.requestRejection(req),
      mobileMemory: () => ctx.get("paMobileMemory") as ReturnType<NonNullable<HttpRouteOptions["mobileMemory"]>>,
      mobileIdentity: () => ctx.get("paMobileIdentity") as ReturnType<NonNullable<HttpRouteOptions["mobileIdentity"]>>,
      mobileSettings: () => ctx.get("paMobileSettings") as ReturnType<NonNullable<HttpRouteOptions["mobileSettings"]>>,
      mobileControl: () => ctx.get("paMobileControl") as ReturnType<NonNullable<HttpRouteOptions["mobileControl"]>>,
      mobileSense: signals.publish,
      edgeSync: edge.sync,
      extension: extensions.handle,
      mobileDashboard: () => ({
        agentmsg: ctx.get("paAgentmsg") as MobileDashboardServices["agentmsg"],
        sense: ctx.get("paSense") as MobileDashboardServices["sense"],
        browser: ctx.get("paBrowser") as MobileDashboardServices["browser"],
      }),
    }).map(route => webServer.register(route));

    return async () => {
      for (const dispose of disposers) {
        try { dispose(); } catch { /* webServer may already be closed */ }
      }
      await signals.clear();
      extensions.close();
      edge.close();
      await service.stop();
    };
  }, "pa-remote: routes & sidecar");
}
