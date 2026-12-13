export {
  resolveConfig,
  saveFileConfig,
  validateConfigUpdate,
  dataRootDirectory,
  defaultSidecarBin,
  type PaRemoteConfig,
  type RemoteConfigSnapshot,
  type RemoteConfigUpdate,
  type ResolvedConfig,
} from "./config.ts";
export { SidecarIpcClient, type IpcResponse } from "./ipc-client.ts";
export { UnifiedPairStore, CODE_ALPHABET, CODE_LENGTH, type PairedDevice, type PairCodeRecord } from "./pair-store.ts";
export { qrMatrix, qrSvg, qrTerminal } from "./qr.ts";
export {
  PaRemoteService,
  buildRemotePairUrl,
  buildLegacyPairUrl,
  detectLocalLanUrls,
  type BrowserLease,
  type PairPayload,
  type PaRemoteStatus,
  type RtcOfferRequest,
  type RtcOfferResponse,
  type SidecarStatus,
} from "./service.ts";
export { createHttpRoutes, type WebRoute } from "./http.ts";
