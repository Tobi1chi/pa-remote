<!-- arch-grower：本文件由 .arch/records.json 生成，请勿手改；用 arch verify / open / rescope / legacy 等命令维护 -->
# 待办项 (Open Items)

## 未关闭

- [OI-01] pa-voice 音频桥接的零 CGO 落地方案：是在 pa-voice 新增原生 Opus 帧透传，还是在 Go sidecar 采用纯 Go Opus 编解码/轻量管线对接现有 PCM 接口？
  - 作用域：voice_bridge · 调研 · 代理处理 · 登记：2026-12-10
- [OI-02] 准备 Cloudflare Workers 自定义域名并真机实测国内三大运营商 4G/5G 蜂窝网到家宽主机的 ICE P2P 打洞成功率，以及对称 NAT 走 Cloudflare Realtime TURN 兜底的实际延迟与全双工打断手感。
  - 作用域：relay_bootstrap, edge_sidecar · 真机实测 · 用户处理 · 登记：2026-12-10
- [OI-03] 敲定 pa-remote://pair 二维码载荷规范（主机静态公钥指纹、一次性配对码、LAN 候选、云端引导地址）以及与 pa-imgateway-app 现有 pa-app-pair / 设备吊销表的共享边界。
  - 作用域：dsh_plugin, control_proxy · 待决策 · 用户处理 · 登记：2026-12-10
- [OI-04] 调研 pa-browser 多任务并行窗口在 Xvfb 下的单窗口隔离抓取路径（X11 单窗口 capture vs CDP screencast → H.264），确保多任务不串画面、不串焦点。
  - 作用域：browser_bridge · 调研 · 代理处理 · 登记：2026-12-10

## 已解决

- [OI-05] 设计云端 Worker 的防蹭防刷限流凭证（基于匿名 roomId 的轻量访问令牌或 HMAC 签名），确保既防匿名白嫖 1 TB TURN 额度，又与主机 E2EE 业务密钥完全隔离。
  - 作用域：relay_bootstrap · 解决：2026-12-13
  - 结论：Worker 缺少密钥时拒绝服务。认证主机与派生的房间凭证分开，冒充主机和无授权均返回 401。
