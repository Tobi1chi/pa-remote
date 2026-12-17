<!-- arch-grower：本文件由 .arch/records.json 生成，请勿手改；用 arch verify / open / rescope / legacy 等命令维护 -->
# 已验证现实事实与硬约束 (Ground Truth)

## 作用域 · global

- [GT-01] pa-remote 专职 DSH 远程接入、端到端加密、多路复用与媒体桥接，彻底移除 Tailscale 依赖。 -> 架构约束：不重写对话、审批、记忆或浏览器业务逻辑，统一收口为三级自适应链路（LAN 直连 → WebRTC ICE P2P → 零知识中继兜底），上游复用 pa-imgateway-app、pa-browser、pa-voice 与聚合读服务。
  - 来源：../pa-mobile/.arch/ground_truth.md · 日期：2026-12-10

## 作用域 · edge_sidecar, relay_bootstrap

- [GT-02] 云端引导与中继层满足内容级零知识（Zero-Knowledge），不持有主机私钥或业务令牌。 -> 架构约束：焊死四道安全锁：1) 配对二维码钉扎主机静态公钥；2) 控制面全程 Noise_IK_25519_ChaChaPoly_SHA256 双向认证加密；3) WebRTC SDP 指纹与 ICE 候选封装在 Noise 密文信道内交换以杜绝 MITM；4) 客户端界面全本地打包，云端仅见匿名 roomId 哈希与密文。
  - 来源：../pa-mobile/.arch/ground_truth.md#GT-02 · 日期：2026-12-10

## 作用域 · edge_sidecar, dsh_plugin

- [GT-03] 主机端采用 TypeScript Cordis 插件外壳 + 纯 Go (pion/webrtc v4) 单二进制 sidecar 架构。 -> 架构约束：sidecar 以 CGO_ENABLED=0 构建，绝不监听公网裸端口，仅经 0600 权限 Unix Domain Socket + 一次性启动令牌与 DSH 插件通信；Linux 下通过 Pdeathsig 与 stdin EOF 双保险防止孤儿进程。
  - 日期：2026-12-10

## 作用域 · dsh_plugin, control_proxy

- [GT-04] 统一设备配对身份并拆分常驻冷控制面与按需热媒体面。 -> 架构约束：继承 pa-mobile GT-02 同一设备配对身份，设备吊销或 4401 失效时同步踢断控制面、浏览器租约及通话媒体轨；后台保活只挂低功耗冷控制面，通话与浏览器观看按需建立 WebRTC PeerConnection 并在退出后立即释放。
  - 来源：../pa-mobile/.arch/ground_truth.md#GT-02 · 日期：2026-12-10
- [GT-14] 手机通过同一配对通道同步边缘命令、执行回执和感知报告。双设备隔离联调验证了令牌轮换、历史清理和重复投递。 -> 架构约束：主机只使用已鉴权身份分发命令。按命令 ID 查询最终结果，普通 report 与 wake 分开。
  - 来源：DSH-OpenPA/docs/design/mobile-edge.md · 日期：2026-12-14

## 作用域 · relay_bootstrap

- [GT-05] 云端引导层默认采用零运维 Cloudflare 技术栈，并保持极简可插拔协议以随时切回 VPS 自托管。 -> 架构约束：抽象为 2 个标准接口（WSS 匿名房间密文转发 + HTTPS 短时 TURN 凭证签发）；默认用 Cloudflare Workers（Durable Objects + WebSocket Hibernation + 自定义域名）配 Cloudflare Realtime TURN（1 TB/月免费），严禁 DO 直接转发音视频/浏览器视频流；预留同协议 Go 单二进制 pa-remote-relay（内嵌 pion/turn）备选。
  - 日期：2026-12-10
- [GT-12] Worker 缺少密钥时拒绝服务。认证主机与派生的房间凭证分开，冒充主机和无授权均返回 401。 -> 架构约束：配对只向手机分发房间权限，主机密钥只驻留主机与 Worker Secrets。媒体 TURN 另用独立凭证。
  - 来源：待办项 OI-05 · 日期：2026-12-13

## 作用域 · browser_bridge

- [GT-06] 浏览器远程通道必须强制执行设备、任务、窗口级只读与接管租约隔离。 -> 架构约束：对齐 pa-mobile GT-04：默认服务端丢弃移动端全部输入帧；仅在 pa-browser 停稳于步骤边界并授予租约后经 DataChannel 放行触摸/键入/验证码；ICE 或传输断线瞬间主动回调撤销写权；短期走 DataChannel 复用只读 RFB 验收，终期托管独立 ffmpeg（无 CGO，x11grab → H.264 zerolatency）推 WebRTC VideoTrack。
  - 来源：../pa-mobile/.arch/ground_truth.md#GT-04 · 日期：2026-12-10

## 作用域 · voice_bridge

- [GT-07] 实时通话摆脱 WebView 与裸 PCM WebSocket，改由 WebRTC Opus 承载音频带宽并预留视频轨。 -> 架构约束：实现 pa-voice 的 AudioTransport 契约（transport-webrtc），移动端走 Opus 24-32 kbps AudioTrack（自带原生 AEC/降噪/抗丢包），保持全双工打断手感并支持 resumeToken 断线续接；同一 PeerConnection 预留 VideoTrack 供后续实时视频通话复用。
  - 来源：../pa-voice/packages/transport-ws/src/protocol.ts · 日期：2026-12-10

## 作用域 · control_proxy, dsh_plugin

- [GT-08] 配对网关提供 /pa-app/mobile/dashboard 并按 X-PA-Remote-Device 与 app.sqlite token 校验设备，复用宿主任务、活动、感知和浏览器状态。端到端测试验证设备错配和吊销后的 401。 -> 架构约束：宿主仍持有业务状态，配对网关只转接有权限的读接口。Noise 加密的 device.revoked 让手机 4401 清除状态，边缘同时撤回媒体和浏览器租约。
  - 来源：test/plugin.test.ts · 日期：2026-12-10
- [GT-09] 配对网关转发移动记忆、个人资料、感知采样。WebRTC 来电 SDP 的加密信令带宿主短时票据。 -> 架构约束：业务读写由 pa-mem 和 pa-ui 处理。手机四类感知采样经 pa-sense SourceSink，边缘校验并清理字段。
  - 来源：src/core/http.ts · 日期：2026-12-10

## 作用域 · browser_bridge, dsh_plugin

- [GT-10] 宿主用 Noise 会话和窗口匹配的边缘写租约管理移动接管。真实 Go sidecar 与 pa-ui 隔离联调通过浏览器 WebRTC 关闭、冷 Noise 断线、sidecar 重启及长于 15 秒的接管。 -> 架构约束：手机接管经配对鉴权和步骤边界确认。写租约用同一 Noise 会话的浏览器窗口校验，关闭后拒绝迟到授权。宿主在新接管前主动对账，持有期间定期对账；恢复任务前按接管令牌撤回写权。
  - 来源：sidecar/internal/edge/edge_test.go · 日期：2026-12-10

## 作用域 · browser_bridge, voice_bridge

- [GT-11] 7800 XT 部署版 sidecar 使用配套 FFmpeg，从 :97 抓取视频。生产只读 WebRTC 探针收到 32 个帧结束标记并完成 H.264 解码。宿主上的 Opus 编解码通过。 -> 架构约束：sidecar 从其二进制目录优先查找 FFmpeg。浏览器画面依赖 x11grab 和 libx264，通话 PCM 桥依赖 libopus。
  - 来源：src/core/service.ts · 日期：2026-12-10

## 作用域 · relay_bootstrap, edge_sidecar

- [GT-13] Cloudflare 自定义域名经 Dart 客户端完成生产 Noise 握手，隔离主机完成配对与重连。 -> 架构约束：启用中继前已有的本地配对需重新扫码取得房间参数。WSS 承载加密控制面，媒体走 WebRTC，未配置 TURN 时依赖直连；蜂窝实测仍由 OI-02 跟踪。
  - 来源：README.md#跨网连接 · 日期：2026-12-13
