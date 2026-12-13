# pa-remote

DSH-OpenPA 的服务端远程接入与媒体边缘插件：彻底摆脱 Tailscale，以 **P2P 优先（LAN 钉扎 TLS 直连 → WebRTC ICE P2P → 零知识中继兜底）** 与 **全程端到端加密（`Noise_IK_25519_ChaChaPoly_SHA256` + SDP-over-Noise + DTLS-SRTP）** 统一承载：

1. **冷控制面**：多路复用透传 `/pa-app/*`（对话、审批、附件、配对）与聚合接口；
2. **热媒体面 · 浏览器观看与接管**：严格只读默认 + 步骤边界（设备 + 任务 + 窗口）租约校验 + 断线即撤销写权 + 独立 `ffmpeg`（零 CGO）H.264 WebRTC VideoTrack；
3. **热媒体面 · 实时音视频通话**：WebRTC Opus AudioTrack（24–32 kbps，自带 AEC/抗丢包）+ 预留 VideoTrack。

## 目录结构（对齐 `.arch/graph.json` 星形骨架）

- `sidecar/` — 纯 Go（`CGO_ENABLED=0`，`pion/webrtc` v4 + `flynn/noise`）单二进制边车（`edge_sidecar` / `control_proxy` / `browser_bridge` / `voice_bridge` / `relay` 客户端）
- `src/` — TypeScript DSH Cordis 宿主插件（`dsh_plugin`）、Unix Socket (`0600`) IPC、统一 `app.sqlite` 配对/吊销、无外部依赖内联 SVG 二维码与桌面 HTTP 接口
- `worker/` — 零运维 Cloudflare Workers 引导与中继（`relay_bootstrap`：Durable Objects WebSocket Hibernation + Cloudflare Realtime TURN 1 TB/月免费）
- `bin/pa-remote-pair.ts` — 终端二维码配对与设备管理 CLI

## 构建与测试

```sh
# 1. 编译纯 Go sidecar（零 CGO 单二进制）
npm run build:sidecar

# 2. 跑 Go 端到端测试（Noise IK / 零知识中继 / WebRTC SDP-over-Noise / 浏览器租约与撤权）
npm run test:sidecar

# 3. 跑 Node 插件联调测试（拉起真实 Go sidecar + SVG 二维码 + 统一 app.sqlite + 设备吊销）
npm test
```

## 电脑与手机扫码配对

### 方式 A：电脑网页（推荐）
启用 `pa-remote` 插件并启动 PA 后，在网页进入 **设置 → 通道 → 手机配对（PA Remote）**，点击 **「添加手机」** 展示二维码，打开手机端 `pa-mobile` 扫码即可完成配对（同局域网自动走钉扎 TLS + Noise IK 直连；配置 `PA_REMOTE_RELAY_URL` 后跨网自动回退零知识中继）。

### 方式 B：终端 CLI
```sh
node bin/pa-remote-pair.ts                 # 打印终端二维码与 pa-remote://pair 链接
node bin/pa-remote-pair.ts list            # 列出已配对手机
node bin/pa-remote-pair.ts revoke <设备ID>  # 解除配对并通知 sidecar 踢断会话与租约
```

## 部署零运维 Cloudflare Worker（可选，用于离家跨网连接）

```sh
cd worker
wrangler secret put RELAY_ACCESS_TOKEN
wrangler secret put CF_TURN_TOKEN_ID
wrangler secret put CF_TURN_API_TOKEN
wrangler deploy
```

在 Cloudflare 控制台为该 Worker 绑定自定义域名（避开 `*.workers.dev` 国内连通问题），并在主机 `.env` 配置：
```env
PA_REMOTE_RELAY_URL=https://relay.yourdomain.com
PA_REMOTE_RELAY_TOKEN=<与 RELAY_ACCESS_TOKEN 相同>
```
