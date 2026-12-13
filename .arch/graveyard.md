<!-- arch-grower：本文件由 .arch/records.json 生成，请勿手改；用 arch verify / open / rescope / legacy 等命令维护 -->
# 废弃分支与踩坑记录 (Graveyard)

- ❌ [节点 edge_sidecar / Tailscale VPN 私网组网 + tailscale serve] 废弃原因：占用手机系统 VPN 槽位，与国内移动代理工具冲突，且强迫用户额外安装维护 Tailscale 客户端，并导致 8765/8787/6087 三个入口割裂。
  - GY-01 · 2026-12-10
- ❌ [节点 edge_sidecar / 纯 Node.js WebRTC C++ addon 或 Go CGO 绑定 FFmpeg] 废弃原因：跨 Linux 发行版与架构编译维护成本高，C++ addon 崩溃会直接拖死整个 DSH 宿主进程；改用纯 Go (CGO_ENABLED=0) pion/webrtc sidecar + 独立受控 ffmpeg 子进程。
  - GY-02 · 2026-12-10
- ❌ [节点 voice_bridge / 沿用 TCP/WebSocket 隧道透明转发裸 PCM 与 noVNC] 废弃原因：双向裸 PCM 占用 ~500-768 kbps 且受 TCP 队头阻塞（HoL）影响，弱网下破坏全双工抢话打断；noVNC 在蜂窝网下高带宽低帧率且触控体验差。
  - GY-03 · 2026-12-10
- ❌ [节点 relay_bootstrap / 经 Cloudflare Worker 明文转发 SDP 或托管客户端 Web UI] 废弃原因：被攻破的 Worker 可篡改明文 SDP 的 DTLS 指纹实施中间人攻击（MITM），或通过下发恶意 JS 窃取用户输入与麦克风，破坏零知识信任边界。
  - GY-04 · 2026-12-10
