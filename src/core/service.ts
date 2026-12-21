import { spawn, type ChildProcess } from "node:child_process";
import { createHash, createHmac, randomBytes } from "node:crypto";
import { existsSync, mkdirSync } from "node:fs";
import { networkInterfaces, tmpdir } from "node:os";
import { delimiter, dirname, join } from "node:path";
import { saveFileConfig, type RemoteConfigSnapshot, type RemoteConfigUpdate, type ResolvedConfig } from "./config.ts";
import { SidecarIpcClient } from "./ipc-client.ts";
import { UnifiedPairStore, type PairedDevice } from "./pair-store.ts";
import { qrSvg, qrTerminal } from "./qr.ts";

export interface HubRoute {
  device: string;
  path: string;
  epoch: number;
  tx: number;
  rx: number;
  pendingBytes: number;
  bytes: Record<string, number>;
  ice: Record<string, string>;
}

export interface SidecarStatus {
  hub?: HubRoute[];
  publicKey: string;
  fingerprint: string;
  certFingerprint: string;
  roomId: string;
  lanPort: number;
  lanScheme: "https" | "http";
  lanUrls: string[];
  relayUrl: string;
  relayConnected: boolean;
  activeSessions: number;
  onlineDevices: string[];
  activeLeases: BrowserLease[];
  activeVoice: number;
}

export interface BrowserLease {
  leaseToken: string;
  deviceId: string;
  taskId: string;
  windowId: string;
  grantedAt?: string;
}

interface BrowserTakeover {
  deviceId: string;
  noiseSessionId: string;
  ipc: SidecarIpcClient;
  deadline?: number;
  lease?: BrowserLease;
  grant?: Promise<{ granted: boolean }>;
  releasing?: boolean;
}

export interface RtcOfferRequest {
  sessionId?: string;
  deviceId?: string;
  kind?: "browser" | "voice" | "probe";
  sdp: string;
  taskId?: string;
  windowId?: string;
  resumeToken?: string;
}

export interface RtcOfferResponse {
  sessionId: string;
  kind: string;
  sdp: string;
  iceServers: Array<{ urls: string[]; username?: string; credential?: string }>;
}

export interface PairPayload {
  code: string;
  expiresAt: number;
  ttlMs: number;
  pairUrl: string;
  legacyPairUrl?: string;
  qrSvg: string;
  qrTerminal?: string;
  publicKey: string;
  fingerprint: string;
  certFingerprint: string;
  roomId: string;
  lanUrl?: string;
  lanUrls: string[];
  relayUrl: string;
}

export interface PaRemoteStatus {
  hub?: HubRoute[];
  running: boolean;
  sidecarReady: boolean;
  sidecarError?: string;
  publicKey: string;
  fingerprint: string;
  certFingerprint: string;
  roomId: string;
  lanUrls: string[];
  relayUrl: string;
  relayConnected: boolean;
  activeSessions: number;
  onlineDevices: string[];
  devices: PairedDevice[];
  activeLeases: BrowserLease[];
  activeVoice: number;
}

export interface Logger {
  info(msg: string): void;
  warn(msg: string): void;
  error(msg: string): void;
}

export interface ServiceOptions {
  config: ResolvedConfig;
  logger?: Logger;
  /** Optional callback into pa-imgateway-app adapter revoke(deviceId). */
  revokeAppAdapter?: (deviceId: string) => Promise<boolean>;
}

export function detectLocalLanUrls(port: number, scheme: "http" | "https" = "https"): string[] {
  const ifaces = networkInterfaces();
  const ips: string[] = [];
  for (const [name, list] of Object.entries(ifaces)) {
    const low = name.toLowerCase();
    if (low.startsWith("utun") || low.startsWith("tun") || low.startsWith("tailscale") || low.startsWith("docker") || low.startsWith("bridge")) {
      continue;
    }
    for (const entry of list ?? []) {
      if (entry.family !== "IPv4" || entry.internal) continue;
      if (entry.address.startsWith("192.168.") || entry.address.startsWith("10.") || /^172\.(1[6-9]|2\d|3[01])\./.test(entry.address)) {
        ips.push(entry.address);
      }
    }
  }
  ips.sort((a, b) => (a.startsWith("192.168.") ? 0 : 1) - (b.startsWith("192.168.") ? 0 : 1));
  return [...new Set(ips)].map(ip => `${scheme}://${ip}:${port}`);
}

/** Builds the canonical `pa-remote://pair?...` URI carrying host pubkey, cert fingerprint, code, LAN & Relay candidates. */
export function buildRemotePairUrl(opts: {
  code: string;
  publicKey?: string;
  certFingerprint?: string;
  roomId?: string;
  lanUrl?: string;
  relayUrl?: string;
  relayToken?: string;
}): string {
  const params = new URLSearchParams();
  params.set("v", "1");
  params.set("code", opts.code);
  if (opts.publicKey) params.set("pk", opts.publicKey);
  if (opts.certFingerprint) params.set("fp", opts.certFingerprint);
  if (opts.roomId) params.set("room", opts.roomId);
  if (opts.lanUrl) params.set("lan", opts.lanUrl.replace(/\/+$/, ""));
  if (opts.relayUrl) params.set("relay", opts.relayUrl.replace(/\/+$/, ""));
  if (opts.relayToken) params.set("rtok", opts.relayToken);
  return `pa-remote://pair?${params.toString()}`;
}

export function buildLegacyPairUrl(hostUrl: string, code: string): string {
  return `pa-app://pair?host=${encodeURIComponent(hostUrl.replace(/\/+$/, ""))}&code=${encodeURIComponent(code)}`;
}

export class PaRemoteService {
  private cfg: ResolvedConfig;
  private readonly logger?: Logger;
  private readonly store: UnifiedPairStore;
  private readonly revokeAppAdapter?: (deviceId: string) => Promise<boolean>;

  private proc?: ChildProcess;
  private ipc?: SidecarIpcClient;
  private ipcToken = "";
  private ipcSocketPath = "";
  private lastSidecarStatus?: SidecarStatus;
  private sidecarError?: string;
  private stopping = false;
  private readonly browserTakeovers = new Map<string, BrowserTakeover>();

  constructor(options: ServiceOptions) {
    this.cfg = options.config;
    this.logger = options.logger;
    this.revokeAppAdapter = options.revokeAppAdapter;
    this.store = new UnifiedPairStore(this.cfg.appStateDir, this.cfg.gatewayStateDir);
  }

  private chooseSocketPath(): string {
    const candidate = join(this.cfg.stateDir, "ipc.sock");
    if (Buffer.byteLength(candidate) <= 96) return candidate;
    const short = createHash("sha256").update(this.cfg.stateDir).digest("hex").slice(0, 12);
    return join(tmpdir(), `pa-rem-${short}.sock`);
  }

  async start(): Promise<void> {
    this.stopping = false;
    mkdirSync(this.cfg.stateDir, { recursive: true, mode: 0o700 });

    if (!existsSync(this.cfg.sidecarBin)) {
      this.sidecarError = `找不到 Go sidecar 二进制：${this.cfg.sidecarBin}（运行 npm run build:sidecar 编译）`;
      this.logger?.warn(this.sidecarError);
      return;
    }

    const helper = join(dirname(this.cfg.sidecarBin), process.platform === "win32" ? "pa-iroh.exe" : "pa-iroh");
    if (!existsSync(helper)) this.logger?.warn("缺少同目录的 pa-iroh，跨网数据将沿用引导连接。请重建 build:sidecar。");

    this.ipcToken = randomBytes(24).toString("base64url");
    this.ipcSocketPath = this.chooseSocketPath();
    this.sidecarError = undefined;

    const args = [
      "--state-dir", this.cfg.stateDir,
      "--dsh-upstream", this.cfg.dshUpstream,
      "--voice-upstream", this.cfg.voiceUpstream,
      "--lan-listen", this.cfg.lanListen,
      "--ipc-socket", this.ipcSocketPath,
    ];
    if (this.cfg.plainLan) args.push("--plain-lan");
    if (this.cfg.relayUrl) args.push("--relay-url", this.cfg.relayUrl);

    const child = spawn(this.cfg.sidecarBin, args, {
      stdio: ["pipe", "pipe", "pipe"],
      env: {
        ...process.env,
        PATH: [dirname(this.cfg.sidecarBin), process.env.PATH].filter(Boolean).join(delimiter),
        PA_REMOTE_IPC_TOKEN: this.ipcToken,
        PA_REMOTE_RELAY_TOKEN: this.cfg.relayAccessToken,
      },
    });
    this.proc = child;
    const ipc = new SidecarIpcClient(this.ipcSocketPath, this.ipcToken);
    this.ipc = ipc;

    await new Promise<void>((resolveReady, rejectReady) => {
      let stdoutBuf = "";
      let stderrBuf = "";
      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          rejectReady(new Error("pa-remote-sidecar 启动超时"));
        }
      }, 10_000);
      timer.unref();

      child.stdout?.on("data", chunk => {
        stdoutBuf += chunk.toString("utf8");
        const nl = stdoutBuf.indexOf("\n");
        if (nl === -1 || settled) return;
        const line = stdoutBuf.slice(0, nl).trim();
        try {
          const parsed = JSON.parse(line) as { ready?: boolean; status?: SidecarStatus };
          if (parsed.ready && parsed.status) {
            this.lastSidecarStatus = parsed.status;
            settled = true;
            clearTimeout(timer);
            resolveReady();
          }
        } catch {
          // ignore non-JSON line
        }
      });
      child.stderr?.on("data", chunk => {
        stderrBuf += chunk.toString("utf8");
      });
      child.on("exit", code => {
        if (this.ipc === ipc) this.ipc = undefined;
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          rejectReady(new Error(`pa-remote-sidecar 退出 (${code}): ${stderrBuf.trim()}`));
        } else if (!this.stopping) {
          this.sidecarError = `sidecar 异常退出 (${code})`;
          this.logger?.warn(this.sidecarError);
        }
      });
    }).catch(err => {
      this.sidecarError = err instanceof Error ? err.message : String(err);
      this.logger?.error(this.sidecarError);
      try { child.kill("SIGTERM"); } catch { /* ignore */ }
      this.proc = undefined;
      this.ipc = undefined;
    });
  }

  async stop(): Promise<void> {
    this.stopping = true;
    const child = this.proc;
    this.proc = undefined;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    await new Promise<void>(resolveStop => {
      const timer = setTimeout(() => {
        try { child.kill("SIGKILL"); } catch { /* ignore */ }
      }, 2000);
      timer.unref();
      child.once("exit", () => { clearTimeout(timer); resolveStop(); });
      try { child.stdin?.end(); child.kill("SIGTERM"); } catch { clearTimeout(timer); resolveStop(); }
    });
  }

  private async fetchSidecarStatus(): Promise<SidecarStatus | undefined> {
    if (!this.ipc) return this.lastSidecarStatus;
    try {
      const s = await this.ipc.call<SidecarStatus>("status");
      this.lastSidecarStatus = s;
      return s;
    } catch {
      return this.lastSidecarStatus;
    }
  }

  async status(): Promise<PaRemoteStatus> {
    const sc = await this.fetchSidecarStatus();
    const devices = this.store.listDevices();
    const fallbackPort = Number(this.cfg.lanListen.split(":").pop()) || 8790;
    const lanUrls = sc?.lanUrls?.length ? sc.lanUrls : detectLocalLanUrls(fallbackPort, this.cfg.plainLan ? "http" : "https");
    return {
      running: Boolean(this.proc && !this.proc.killed),
      sidecarReady: Boolean(sc?.publicKey),
      sidecarError: this.sidecarError,
      publicKey: sc?.publicKey ?? "",
      fingerprint: sc?.fingerprint ?? "",
      certFingerprint: sc?.certFingerprint ?? "",
      roomId: sc?.roomId ?? "",
      lanUrls,
      relayUrl: sc?.relayUrl || this.cfg.relayUrl,
      relayConnected: sc?.relayConnected ?? false,
      activeSessions: sc?.activeSessions ?? 0,
      hub: sc?.hub ?? [],
      onlineDevices: sc?.onlineDevices ?? [],
      devices,
      activeLeases: sc?.activeLeases ?? [],
      activeVoice: sc?.activeVoice ?? 0,
    };
  }

  async createPairSession(opts: { lanUrl?: string; includeTerminalQr?: boolean } = {}): Promise<PairPayload> {
    const sc = await this.fetchSidecarStatus();
    const { code, expiresAt } = this.store.createPairCode(this.cfg.pairTtlMs);
    const lanUrls = sc?.lanUrls?.length ? sc.lanUrls : detectLocalLanUrls(8790, this.cfg.plainLan ? "http" : "https");
    const chosenLan = opts.lanUrl?.trim() || lanUrls[0];
    const relayUrl = sc?.relayUrl || this.cfg.relayUrl;

    const pairUrl = sc?.publicKey
      ? buildRemotePairUrl({
          code,
          publicKey: sc.publicKey,
          certFingerprint: sc.certFingerprint,
          roomId: sc.roomId,
          lanUrl: chosenLan,
          relayUrl: relayUrl || undefined,
          relayToken: relayUrl && this.cfg.relayAccessToken
            ? createHmac("sha256", this.cfg.relayAccessToken).update("peer:" + sc.roomId).digest("hex")
            : undefined,
        })
      : buildLegacyPairUrl(chosenLan || this.cfg.dshUpstream, code);

    const legacyPairUrl = chosenLan ? buildLegacyPairUrl(chosenLan, code) : undefined;
    return {
      code,
      expiresAt,
      ttlMs: this.cfg.pairTtlMs,
      pairUrl,
      legacyPairUrl,
      qrSvg: qrSvg(pairUrl),
      ...(opts.includeTerminalQr ? { qrTerminal: qrTerminal(pairUrl) } : {}),
      publicKey: sc?.publicKey ?? "",
      fingerprint: sc?.fingerprint ?? "",
      certFingerprint: sc?.certFingerprint ?? "",
      roomId: sc?.roomId ?? "",
      lanUrl: chosenLan,
      lanUrls,
      relayUrl,
    };
  }

  listDevices(): PairedDevice[] {
    return this.store.listDevices();
  }

  authenticates(deviceId: string, token: string): boolean {
    return this.store.authenticates(deviceId, token);
  }

  /** Unified revocation (GT-02 + GT-04): revokes SQLite token, gateway binding, pa-imgateway-app WS, AND Go sidecar Noise/WebRTC/browser leases. */
  async revokeDevice(deviceId: string): Promise<{ removed: boolean; kicked: number }> {
    let removed = false;
    if (this.revokeAppAdapter) {
      try {
        removed = await this.revokeAppAdapter(deviceId);
      } catch {
        // fallback to direct store cleanup below
      }
    }
    if (!removed) {
      removed = await this.store.revokeDevice(deviceId);
    }
    let kicked = 0;
    if (this.ipc) {
      try {
        const res = await this.ipc.call<{ kicked?: number }>("device.revoke", { deviceId });
        kicked = res.kicked ?? 0;
      } catch {
        // sidecar may not be running
      }
    }
    return { removed, kicked };
  }

  configSnapshot(): RemoteConfigSnapshot {
    return {
      lanListen: this.cfg.lanListen,
      relayUrl: this.cfg.relayUrl,
      hasRelayAccessToken: Boolean(this.cfg.relayAccessToken),
      pairTtlMs: this.cfg.pairTtlMs,
      dshUpstream: this.cfg.dshUpstream,
    };
  }

  /** Persists config.json (0600) and hot-restarts the Go sidecar if network settings changed. */
  async updateConfig(patch: RemoteConfigUpdate): Promise<{ config: RemoteConfigSnapshot; restarted: boolean; status: PaRemoteStatus }> {
    const saved = saveFileConfig(this.cfg.stateDir, patch);
    const prevLan = this.cfg.lanListen;
    const prevRelay = this.cfg.relayUrl;
    const prevToken = this.cfg.relayAccessToken;

    this.cfg = {
      ...this.cfg,
      lanListen: saved.lanListen ?? this.cfg.lanListen,
      relayUrl: (saved.relayUrl ?? this.cfg.relayUrl).replace(/\/+$/, ""),
      relayAccessToken: patch.clearRelayAccessToken ? "" : (saved.relayAccessToken ?? this.cfg.relayAccessToken),
      pairTtlMs: saved.pairTtlMs ?? this.cfg.pairTtlMs,
    };

    const needsRestart = prevLan !== this.cfg.lanListen || prevRelay !== this.cfg.relayUrl || prevToken !== this.cfg.relayAccessToken;
    let restarted = false;
    if (needsRestart && this.proc) {
      await this.stop();
      await this.start();
      restarted = true;
    }
    return { config: this.configSnapshot(), restarted, status: await this.status() };
  }

  async grantBrowserLease(lease: BrowserLease): Promise<{ granted: boolean }> {
    if (!this.ipc) throw new Error("pa-remote sidecar 未运行");
    return this.ipc.call<{ granted: boolean }>("browser.lease.grant", lease);
  }

  reserveBrowserTakeover(deviceId: string, noiseSessionId: string, leaseToken: string): boolean {
    if (!this.ipc || this.stopping) return false;
    this.browserTakeovers.set(leaseToken, {
      deviceId, noiseSessionId, ipc: this.ipc,
    });
    return true;
  }

  armBrowserTakeover(leaseToken: string): void {
    const takeover = this.browserTakeovers.get(leaseToken);
    if (takeover) takeover.deadline = Date.now() + 15_000;
  }

  async hasBrowserTakeover(leaseToken: string): Promise<boolean> {
    const takeover = this.browserTakeovers.get(leaseToken);
    if (!takeover || this.ipc !== takeover.ipc) return false;
    if (takeover.releasing) return false;
    const { deviceId, noiseSessionId, lease } = takeover;
    const status = await takeover.ipc.call<{ leases: BrowserLease[]; sessionAlive: boolean }>(
      "browser.lease.status", { deviceId, noiseSessionId }, 1000,
    ).catch(error => {
      if (this.ipc === takeover.ipc) throw error;
      return undefined;
    });
    if (this.ipc !== takeover.ipc || takeover.releasing || !status?.sessionAlive) return false;
    if (!lease) return Boolean(takeover.grant || takeover.lease) ||
      takeover.deadline === undefined || Date.now() < takeover.deadline;
    return status.leases.some(active => active.leaseToken === leaseToken && active.deviceId === deviceId);
  }

  async releaseBrowserTakeover(leaseToken: string): Promise<void> {
    const takeover = this.browserTakeovers.get(leaseToken);
    if (!takeover) return;
    takeover.releasing = true;
    await takeover.grant?.catch(() => {});
    if (this.ipc === takeover.ipc) {
      try {
        await takeover.ipc.call("browser.lease.revoke", { leaseToken, reason: "hand-back" }, 1000);
      } catch (error) {
        if (this.ipc === takeover.ipc) throw error;
      }
    }
    this.browserTakeovers.delete(leaseToken);
  }

  async grantMobileBrowserLease(lease: BrowserLease, noiseSessionId: string): Promise<{ granted: boolean }> {
    const takeover = this.browserTakeovers.get(lease.leaseToken);
    if (!takeover || takeover.deviceId !== lease.deviceId || takeover.noiseSessionId !== noiseSessionId ||
        this.ipc !== takeover.ipc || takeover.releasing) {
      return { granted: false };
    }
    if (takeover.grant) return { granted: false };
    if (takeover.lease) {
      const sameTarget = takeover.lease.taskId === lease.taskId && takeover.lease.windowId === lease.windowId;
      return { granted: sameTarget && await this.hasBrowserTakeover(lease.leaseToken) };
    }
    if (takeover.deadline === undefined || Date.now() >= takeover.deadline || this.stopping) return { granted: false };
    takeover.grant = takeover.ipc.call("browser.lease.grant", { ...lease, noiseSessionId });
    try {
      const result = await takeover.grant;
      if (result.granted) takeover.lease = lease;
      return { granted: result.granted && this.ipc === takeover.ipc && !takeover.releasing };
    } finally {
      takeover.grant = undefined;
    }
  }

  async revokeBrowserLease(opts: { leaseToken?: string; taskId?: string; reason?: string }): Promise<{ revoked: boolean }> {
    if (!this.ipc) throw new Error("pa-remote sidecar 未运行");
    return this.ipc.call<{ revoked: boolean }>("browser.lease.revoke", opts);
  }

  async revokeMobileBrowserLease(deviceId: string, noiseSessionId: string, leaseToken: string): Promise<boolean> {
    const takeover = this.browserTakeovers.get(leaseToken);
    if (!takeover || takeover.deviceId !== deviceId || takeover.noiseSessionId !== noiseSessionId) return false;
    await this.releaseBrowserTakeover(leaseToken);
    return true;
  }

  async rtcOffer(req: RtcOfferRequest): Promise<RtcOfferResponse> {
    if (!this.ipc) throw new Error("pa-remote sidecar 未运行");
    return this.ipc.call<RtcOfferResponse>("rtc.offer", req, 10_000);
  }

  async rtcIce(req: { sessionId: string; candidate: string; sdpMid?: string; sdpMLineIndex?: number }): Promise<{ ok: boolean }> {
    if (!this.ipc) throw new Error("pa-remote sidecar 未运行");
    return this.ipc.call<{ ok: boolean }>("rtc.ice", req);
  }

  async rtcClose(sessionId: string): Promise<{ closed: boolean }> {
    if (!this.ipc) throw new Error("pa-remote sidecar 未运行");
    return this.ipc.call<{ closed: boolean }>("rtc.close", { sessionId });
  }
}
