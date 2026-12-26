# pa-remote

[Hub v2 升级、回退、协议样例与排障](docs/hub-v2.md)

DSH-OpenPA 的远程接入与媒体插件。局域网通过钉扎的 TLS 引导，跨网通过 Cloudflare Worker 的房间引导。两端使用 Noise IK 认证设备，再升级到 Iroh QUIC。直连不通时使用官方开发 Relay。

1. 消息、审批、文件、边缘感知与扩展共用可靠 Hub 流。
2. 浏览器由 FFmpeg 从独立显示器采集 H.264，经同一 Iroh 端点上的独立 MoQ 连接发布。默认只读。接管须匹配设备、任务、窗口与租约，断线撤权。
3. 语音以 20 ms Opus 数据报双向传输。控制、字幕与状态走可靠流。手机负责原生录放音和系统回声处理。

## 目录结构（对齐 `.arch/graph.json` 星形骨架）

- `iroh/src/` — 三端共享的 Rust 会话、选路、认证、文件传输、Opus 和 MoQ
- `iroh/src/host/` — 主机入口、IPC、HTTP/WS 代理、通话上游与浏览器租约。一个进程管理所有连接，浏览器按需启动 FFmpeg
- `src/` — TypeScript DSH Cordis 宿主插件（`dsh_plugin`）、Unix Socket (`0600`) IPC、统一 `app.sqlite` 配对/吊销、无外部依赖内联 SVG 二维码与桌面 HTTP 接口
- `worker/` — Cloudflare Worker 引导与中继（`relay_bootstrap`，Durable Objects WebSocket Hibernation）
- `bin/pa-remote-pair.ts` — 终端二维码配对与设备管理 CLI

## 构建与测试

```sh
# 1. 编译 Rust 主机程序，需 rustup 和系统 C 编译器
npm run build:sidecar

# 2. 运行 Rust 回归检查
npm run test:sidecar

# 3. 跑 Node 插件联调测试（拉起真实 Rust sidecar + SVG 二维码 + 统一 app.sqlite + 设备吊销）
npm test
```

## 语音连接与结束

手机和主机通过 `media.control / media.event` 交换通话状态。收到 `hello.ok` 后仍要等待 `state.connection=live`。如果 pa-voice 连接建立失败或通话中 WebSocket 异常断开，sidecar 优先保留已有的错误或忙线提示，缺少提示时补发简短的错误说明，随后发送 `state.connection=ended`。正常结束只转发一次结束状态。手机主动挂断时，sidecar 会在关闭上游前最多等待 250 毫秒写出挂断消息。

手机检测到 Iroh 传输中断后有 12 秒恢复窗口。期间保留原会话，恢复后继续使用同一条上游连接。恢复超时、明确关闭、控制隧道断开或设备授权撤销时会清理相应资源。浏览器的控制租约仍在断线时立即撤销。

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

默认关闭 workers.dev 和预览 URL。部署时保留相同的 `--domain` 参数。健康检查可公开访问。缺少主机密钥时，Worker 拒绝所有房间请求。主机使用 Authorization 请求头认证，配对二维码仅携带由主机派生的房间访问凭证。手机无法使用它替换主机。

在主机网页的「设置 → 通道 → 手机配对」填入中继地址和主机密钥，或配置环境变量 `PA_REMOTE_RELAY_URL`、`PA_REMOTE_RELAY_TOKEN` 并重启。私有运行目录的 `pa-remote/config.json` 设置优先于环境变量。主机连接 Worker 时遵守 `HTTPS_PROXY`、`ALL_PROXY` 和 `NO_PROXY`，仅支持 HTTP 代理，其他类型的代理按直连处理。原有局域网配对不受影响。首次启用中继、更换域名或轮换密钥后，手机需要重新扫描配对码以获得新参数。

关闭手机 Wi-Fi 后确认可以连接。客户端优先走局域网，失败时经 WSS 在加密房间中交换 Noise 密文。服务端只接受已完成配对的密钥，首次配对请求除外。

## 媒体依赖

语音在 Rust 内直接编解码，浏览器需要含 libx264 和 x11grab 的 FFmpeg。手机与主机必须同时支持 Iroh 媒体。主机设置中的「测 Iroh」向一台已连接的原生手机发请求，显示控制消息往返耗时。没有设备时会提示不可用。Worker 可以转送加密的 Hub 业务和恢复会话，音频、视频依赖 Iroh 可用。

## 手机上的快捷设置

已配对的手机可用 `GET /pa-app/mobile/settings` 读取主 PA 的模型、免打扰和主动找你的次数，用 `POST` 每次改一项：`model`（`provider/model`，须在已列出的模型里）、`quietMinutes`（从现在起安静的分钟数，最长 1440，0 为结束）、`quietDaily`（每天固定时段的开关）或 `dailyNotifyCap`（2、5、10）。实际读写由 `pa-agentmsg` 的 `paMobileSettings` 服务完成，与网页设置写入同一份配置。审批开关不在其中，只能在电脑上改。

`POST /pa-app/mobile/stop` 让主 PA 立刻停下：中断当前这一轮和她派出去的编程、浏览器子任务，返回 `stopped`、`workers`、`background`、`settled`。已经完成的步骤不会撤销，她和子任务放在后台的命令继续运行，数量见 `background`。还没读到的消息留到下一次。由 `pa-agentmsg` 的 `paMobileControl` 服务完成。

## 手机通知规则技能

插件附带 [`phone-rules`](skills/phone-rules/SKILL.md) 技能，教 PA 用手机本地规则过滤和去重通知。它随插件注册和卸载，不用另外安装。主 PA 用 `pa guide '{"name":"phone-rules"}'` 读取，这需要主机带有 `pa guide` 命令。

## 手机运行状态

在 OpenPA 部署目录执行 `node modules/pa-remote/bin/pa-mobile-status.ts --data-dir run/data --hours 48`。该命令以只读方式读取 app.sqlite 的连接、感知分段时钟和命令回执。edge_transfer、edge_command_history 不复制观测值及命令正文，保留窗口 14 天，在有同步时清理。配套的 pa-imgateway/app 写入连接记录。缺失表返回 null。手机与主机的时钟可能不同。
