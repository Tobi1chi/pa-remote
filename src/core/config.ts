import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export interface PaRemoteConfig {
  dataDir?: string;
  dshUpstream?: string;
  voiceUpstream?: string;
  lanListen?: string;
  plainLan?: boolean;
  relayUrl?: string;
  relayAccessToken?: string;
  sidecarBin?: string;
  pairTtlMs?: number;
}

export interface RemoteConfigUpdate {
  lanListen?: string;
  relayUrl?: string;
  relayAccessToken?: string;
  clearRelayAccessToken?: boolean;
  pairTtlMs?: number;
}

export interface RemoteConfigSnapshot {
  lanListen: string;
  relayUrl: string;
  hasRelayAccessToken: boolean;
  pairTtlMs: number;
  dshUpstream: string;
}

export interface ResolvedConfig {
  dataRoot: string;
  stateDir: string;
  appStateDir: string;
  gatewayStateDir: string;
  dshUpstream: string;
  voiceUpstream: string;
  lanListen: string;
  plainLan: boolean;
  relayUrl: string;
  relayAccessToken: string;
  sidecarBin: string;
  pairTtlMs: number;
}

export function dataRootDirectory(explicit?: string): string {
  if (explicit && explicit.trim()) return resolve(explicit.trim());
  if (process.env.PA_DATA_DIR?.trim()) return resolve(process.env.PA_DATA_DIR.trim());
  const dshHome = process.env.DSH_HOME?.trim() || join(homedir(), ".dsh");
  return resolve(dshHome, "pa");
}

export function defaultSidecarBin(): string {
  const here = fileURLToPath(new URL("../../bin/pa-remote-sidecar", import.meta.url));
  return here;
}

export function loadFileConfig(stateDir: string): Partial<PaRemoteConfig> {
  const path = join(stateDir, "config.json");
  if (!existsSync(path)) return {};
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8")) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Partial<PaRemoteConfig>)
      : {};
  } catch {
    return {};
  }
}

export function validateConfigUpdate(patch: RemoteConfigUpdate): RemoteConfigUpdate {
  const out: RemoteConfigUpdate = {};
  if (patch.lanListen !== undefined) {
    const v = patch.lanListen.trim();
    if (v && !/^(?:[0-9a-fA-F.:[\]]*)?:\d{1,5}$/.test(v)) {
      throw new Error("局域网监听地址格式应如 :8790 或 0.0.0.0:8790");
    }
    out.lanListen = v;
  }
  if (patch.relayUrl !== undefined) {
    const v = patch.relayUrl.trim().replace(/\/+$/, "");
    if (v) {
      let parsed: URL;
      try { parsed = new URL(v); } catch { throw new Error("中继地址必须是有效的 https:// 或 http:// 地址"); }
      if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
        throw new Error("中继地址必须使用 https:// 或 http://");
      }
    }
    out.relayUrl = v;
  }
  if (patch.clearRelayAccessToken === true) {
    out.clearRelayAccessToken = true;
  } else if (patch.relayAccessToken !== undefined && patch.relayAccessToken.trim() !== "") {
    out.relayAccessToken = patch.relayAccessToken.trim();
  }
  if (patch.pairTtlMs !== undefined) {
    const ttl = Math.trunc(Number(patch.pairTtlMs));
    if (!Number.isFinite(ttl) || ttl < 60_000 || ttl > 3_600_000) {
      throw new Error("配对码有效期需在 1 到 60 分钟之间");
    }
    out.pairTtlMs = ttl;
  }
  return out;
}

/** Saves editable pa-remote settings to `<stateDir>/config.json` (mode 0600) without exposing secrets. */
export function saveFileConfig(stateDir: string, patch: RemoteConfigUpdate): Partial<PaRemoteConfig> {
  const valid = validateConfigUpdate(patch);
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const current = loadFileConfig(stateDir);
  const next: Partial<PaRemoteConfig> = { ...current };
  if (valid.lanListen !== undefined) next.lanListen = valid.lanListen;
  if (valid.relayUrl !== undefined) next.relayUrl = valid.relayUrl;
  if (valid.clearRelayAccessToken) delete next.relayAccessToken;
  else if (valid.relayAccessToken !== undefined) next.relayAccessToken = valid.relayAccessToken;
  if (valid.pairTtlMs !== undefined) next.pairTtlMs = valid.pairTtlMs;

  const path = join(stateDir, "config.json");
  writeFileSync(path, JSON.stringify(next, null, 2) + "\n", { mode: 0o600 });
  try { chmodSync(path, 0o600); } catch { /* ignore */ }
  return next;
}

export function resolveConfig(input: PaRemoteConfig = {}): ResolvedConfig {
  const dataRoot = dataRootDirectory(input.dataDir);
  const stateDir = join(dataRoot, "pa-remote");
  const file = loadFileConfig(stateDir);

  return {
    dataRoot,
    stateDir,
    appStateDir: join(dataRoot, "pa-imgateway", "app"),
    gatewayStateDir: join(dataRoot, "pa-imgateway", "gateway"),
    dshUpstream: file.dshUpstream ?? input.dshUpstream ?? process.env.PA_REMOTE_DSH_UPSTREAM ?? "http://127.0.0.1:8765",
    voiceUpstream: file.voiceUpstream ?? input.voiceUpstream ?? process.env.PA_REMOTE_VOICE_UPSTREAM ?? "ws://127.0.0.1:8787/ws",
    lanListen: file.lanListen ?? input.lanListen ?? process.env.PA_REMOTE_LAN_LISTEN ?? ":8790",
    plainLan: file.plainLan ?? input.plainLan ?? process.env.PA_REMOTE_PLAIN_LAN === "1",
    relayUrl: (file.relayUrl ?? input.relayUrl ?? process.env.PA_REMOTE_RELAY_URL ?? "").replace(/\/+$/, ""),
    relayAccessToken: file.relayAccessToken ?? input.relayAccessToken ?? process.env.PA_REMOTE_RELAY_TOKEN ?? "",
    sidecarBin: file.sidecarBin ?? input.sidecarBin ?? process.env.PA_REMOTE_SIDECAR_BIN ?? defaultSidecarBin(),
    pairTtlMs: file.pairTtlMs ?? input.pairTtlMs ?? 5 * 60_000,
  };
}
