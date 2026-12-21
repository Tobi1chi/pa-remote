# pa-remote

[Hub v2 升级、回退、协议样例与排障](docs/hub-v2.md)

DSH-OpenPA 的服务端远程接入与媒体边缘插件：彻底摆脱 Tailscale，以 **P2P 优先（LAN 钉扎 TLS 直连 → WebRTC ICE P2P → 零知识中继兜底）** 与 **全程端到端加密（`Noise_IK_25519_ChaChaPoly_SHA256` + SDP-over-Noise + DTLS-SRTP）** 统一承载：

1. **冷控制面**：多路复用透传 `/pa-app/*`（对话、审批、附件、配对）与聚合接口；
2. **热媒体面 · 浏览器观看与接管**：严格只读默认 + 步骤边界（设备 + 任务 + 窗口）租约校验 + 断线即撤销写权 + 独立 `ffmpeg`（零 CGO）H.264 WebRTC VideoTrack；
3. **热媒体面 · 实时音视频通话**：WebRTC Opus AudioTrack（24–32 kbps，自带 AEC/抗丢包）+ 预留 VideoTrack。

## 目录结构（对齐 `.arch/graph.json` 星形骨架）

- `sidecar/` — 纯 Go（`CGO_ENABLED=0`，`pion/webrtc` v4 + `flynn/noise`）单二进制边车（`edge_sidecar` / `control_proxy` / `browser_bridge` / `voice_bridge` / `relay` 客户端）
- `src/` — TypeScript DSH Cordis 宿主插件（`dsh_plugin`）、Unix Socket (`0600`) IPC、统一 `app.sqlite` 配对/吊销、无外部依赖内联 SVG 二维码与桌面 HTTP 接口
- `worker/` — Cloudflare Worker 引导与中继（`relay_bootstrap`，Durable Objects WebSocket Hibernation，可选 Cloudflare Realtime TURN）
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

## 语音连接与结束

手机和主机通过 `pa-voice-ctrl` 交换通话状态。收到 `hello.ok` 后仍要等待 `state.connection=live`。如果 pa-voice 连接建立失败或通话中 WebSocket 异常断开，sidecar 优先保留已有的错误或忙线提示，缺少提示时补发简短的错误说明，随后发送 `state.connection=ended`。正常结束只转发一次结束状态。手机主动挂断时，sidecar 会在关闭上游前最多等待 250 毫秒写出挂断消息。

语音 ICE 进入 `Disconnected` 后有 12 秒恢复窗口。期间保留原会话，恢复后继续使用同一条上游连接。进入 `Failed`、明确关闭、控制隧道断开或设备授权撤销时会清理相应资源。浏览器的控制租约仍在断线时立即撤销。

## 电脑与手机扫码配对

### 方式 A：电脑网页（推荐）
启用 `pa-remote` 插件并启动 PA 后，在网页进入 **设置 → 通道 → 手机配对（PA Remote）**，点击 **「添加手机」** 展示二维码，打开手机端 `pa-mobile` 扫码即可完成配对（同局域网自动走钉扎 TLS + Noise IK 直连；配置 `PA_REMOTE_RELAY_URL` 后跨网自动回退零知识中继）。

### 方式 B：终端 CLI
```sh
node bin/pa-remote-pair.ts                 # 打印终端二维码与 pa-remote://pair 链接
node bin/pa-remote-pair.ts list            # 列出已配对手机
node bin/pa-remote-pair.ts revoke <设备ID>  # 解除配对并通知 sidecar 踢断会话与租约
```

## 跨网连接

在 Cloudflare 账号下选择一个空闲子域名，确保有权部署 Worker 并绑定域名。准备一个独立的高熵随机主机密钥。仅在主机和 Worker Secrets 保存这个密钥，避免将其写入仓库、网址或日志。

```sh
cd worker
wrangler deploy --domain relay.yourdomain.com
wrangler secret put RELAY_ACCESS_TOKEN
curl -fsS https://relay.yourdomain.com/health
```

默认关闭 workers.dev 和预览 URL。部署时保留相同的 `--domain` 参数。健康检查可公开访问。缺少主机密钥时，Worker 拒绝所有房间和 ICE 凭证请求。主机使用 Authorization 请求头认证，配对二维码仅携带由主机派生的房间访问凭证。手机无法使用它替换主机或申请 TURN 凭证。

在主机网页的「设置 → 通道 → 手机配对」填入中继地址和主机密钥，或配置环境变量 `PA_REMOTE_RELAY_URL`、`PA_REMOTE_RELAY_TOKEN` 并重启。私有运行目录的 `pa-remote/config.json` 设置优先于环境变量。原有局域网配对不受影响。首次启用中继、更换域名或轮换密钥后，手机需要重新扫描配对码以获得新参数。

关闭手机 Wi-Fi 后确认可以连接。客户端优先走局域网，失败时经 WSS 在加密房间中交换 Noise 密文。服务端只接受已完成配对的密钥，首次配对请求除外。

## 可选的 TURN 媒体中继

控制面可在没有 TURN 的情况下运行。语音与浏览器视频使用 WebRTC，默认借助 STUN 直连。若网络阻止直连，可在 Cloudflare Realtime 创建专用 TURN 密钥，再把密钥 ID 和对应的密钥内容分别写入以下 Worker Secrets。

```sh
wrangler secret put CF_TURN_TOKEN_ID
wrangler secret put CF_TURN_API_TOKEN
```

请勿使用账号级 API Token 代替 TURN 密钥。主机从 Worker 获取短时 ICE 凭证，再经加密通道交给手机。媒体流不经 Durable Object。参见 [Cloudflare TURN 凭证说明](https://developers.cloudflare.com/realtime/turn/generate-credentials/)。

## 手机运行状态

在 OpenPA 部署目录执行 `node modules/pa-remote/bin/pa-mobile-status.ts --data-dir run/data --hours 48`。该命令以只读方式读取 app.sqlite 的连接、感知分段时钟和命令回执。edge_transfer、edge_command_history 不复制观测值及命令正文，保留窗口 14 天，在有同步时清理。配套的 pa-imgateway/app 写入连接记录。缺失表返回 null。手机与主机的时钟可能不同。
