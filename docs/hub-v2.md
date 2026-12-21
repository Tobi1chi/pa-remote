# Hub v2 运行与接入

## Iroh 数据路径

主机和手机共享 [Rust 核心](../iroh/src/lib.rs)，依赖版本锁在 Cargo.lock，使用 [Iroh 1.7.0](https://docs.rs/iroh/1.7.0/iroh/)。跨网沿现有 Worker 建立加密控制连接后，手机提交本次 Iroh 端点 ID。主机返回临时 EndpointAddr。两端按交换的 ID 建立 QUIC 连接，关闭公共地址发布和查找。Iroh 使用默认官方开发 Relay。无需自建 VPS。Worker 没有运行 Iroh Relay 适配器。局域网从钉扎连接升级，同样使用 Iroh。

在 pa-remote 目录执行 `npm run build:sidecar`。`iroh/rust-toolchain.toml` 固定 Rust 工具链。发布构建可设 `PA_IROH_RELEASE=1`。主机只安装 `bin/pa-remote-sidecar`。它直接链接共享库，所有登录和路径驻留同一进程。手机通过 C ABI 或 JNI 向 Rust 移交一个私有 socketpair 端点，原生侧保管密钥、任务清单、业务收件箱及系统资源。

- `session.rs` 和 `link.rs` 共同处理 Noise IK、16 KB 分帧、确认、重放、流控和路径代次。`client.rs` 负责移动端恢复路径、媒体订阅和本地消息。`host/` 负责主机 IPC、引导、设备撤销、代理和租约。
- `files.rs` 从原生暂存文件读取指定块，生成 POST、PUT、GET 和 DELETE 请求，按服务端确认位置续传。下载响应核对范围后写入、同步磁盘，再回报偏移。接收端落盘事务与附件归属仍由 pa-imgateway/app 持有。
- `audio.rs` 在两端处理 Opus。语音重连按新路径重置接收序号，暂停期间不推进播放回执。`video.rs` 提供独立的 MoQ 视频流。浏览器输入只允许授权的 CDP 目标，交还后取消未完成的查询。

## 上线与回退

配套发布 pa-imgateway/app、pa-remote 的 TS 与配套 Rust sidecar，然后升级手机。保留 app.sqlite、配对目录、收件箱和未完成的 .part。先给主机进程设 `PA_REMOTE_HUB=设备ID`，多个 ID 用英文逗号隔开。重启后只允许名单内的设备升级。`0` 关闭，`1` 或未设置允许全部支持的设备。手机「设置 → 文件传输 → 统一通信 Hub」可以独立回退。切开关会重连，请在通话结束后操作。旧版仍用原配对发消息。正在排队的文件等待两端重新支持 v2，再从已确认位置继续。无需重置设备。

主机收件箱默认位于 app 状态目录的 `inbox/device.inbox`。设置 `PA_HUB_INBOX` 时以该目录为根，其下仍按目的地区分。文件名采用主机 UUID 和经过清理的展示名。普通收件不进入 PA 对话，不触发分析。聊天使用 `pa.chat`，复用原附件表、设备归属和保留策略。收件箱已提交文件由用户管理。上传进度和回执在 app.sqlite 的 `hub_transfer`。默认未完成记录闲置 24 小时后由维护任务清理，完成记录保留 30 天。不要单独清空索引再恢复上传。

## 线协议与排障

- 设备完成现有 Noise IK 和登录，收到 welcome 后发 `{"t":"hub.open"}`。主机接受后回 `{"t":"hub.ready","id":"<随机会话>","epoch":1,"ack":0}`。旧端继续用 v1。v2 只改变传输层，原聊天帧仍用 v1。
- `hub.iroh` 携带临时手机端点 ID。主机用 `hub.iroh.addr` 回传 EndpointAddr。QUIC ALPN 为 `openpa/hub/2`，每个连接一条双向有序流，传输单元为 4 字节大端长度加 Noise 包。手机在新流独立完成 Noise IK 后发 `{"t":"hub.attach","id":"<原会话>","epoch":1,"ack":7}`。主机核验公钥、会话与代次，回复下一代 ready，确认后退休旧路径。`hub.recover` 可在旧连接上恢复未确认的升级。`hub.reset` 触发重建，`hub.end` 显式退出。意外断连保留 60 秒。
- Iroh 在同一连接上动态选择 IP 或官方 Relay。两端分别按本地选中路径记录 `iroh-direct` 和 `iroh-relay`，变化不增加 Hub epoch。单独的 `relay` 表示 Worker 引导连接。受限的传输要求当前使用 IP，并在发送方向将 QUIC 流钉到该 IP 路径，避免重发经中继。该路径失效时关闭此 Iroh 连接，按原会话恢复、按文件确认位置续传。两端临时选路不一致时仅返回无正文的 direct-required 状态。
- 仅在隔离主机上设 `PA_IROH_RELAY_ONLY=1` 并重启，可禁用该端 IP 传输来验证官方 Relay。去掉开关后重启，核对两端选中路径、实际业务字节和接收回执。测试只发送合成小文件。
- Noise 内部帧最大 16000 字节。第 0 字节为 2，第 1 字节为末片标志，后接两个大端 uint64，分别表示序号和连续接收确认。序号从 1 开始，0 为纯 ACK。`02 01 0000000000000001 0000000000000000` 后可接 UTF-8 `{"t":"ping"}`。同一消息各片同号。带正文时移除 bodyB64，单行 JSON 后接 0x0a 和原始字节。单条逻辑消息最多 8 MiB，未确认窗口 12 MiB。Worker 外层沿用 blob。控制、交互、事件、批量流分别计数，共用有序通道。音频和画面不进入重放队列。
- 传输 ACK 仅用于会话重放。手机按原 clientId、seq 及业务 ACK 管理消息。切路时失效的扩展请求占位为 `hub.skip`，调用方按原请求 ID 查结果。文件恢复以落盘进度为准。
- 上传以 Bearer 和已绑定设备请求 `POST /pa-app/files/hub/<requestId>`，头为 X-File-Name（百分号编码）、Content-Type、X-File-Size 和 X-File-Destination。响应 `{"id":"<引用>","state":"open","offset":0,"size":123,"block":262144}`。PUT 同一路径附 X-File-Offset 和至多 256 KiB 正文。每块落盘后确认，重复 POST 查询。只有 committed 可引用。DELETE 取消未完成项，已提交项返回完成凭证。下载 `GET /pa-app/files/<引用>`，按 Range 读取，校验 206 与 Content-Range。主机归属以已认证设备、配对代次、请求 ID 为准。聊天默认 50 MiB，收件箱单文件 1 GiB，每设备最多 32 个未完成项和 2 GiB 未传量。
- `paRemote.status().hub` 提供设备、path、epoch、rx/tx、pendingBytes、bytes 和 media。`hub.status` 返回当前设备的媒体类型与选路。语音沿用 Hub 的 Iroh 路径，浏览器按独立 MoQ 连接上报。无路径时显示类型，不能由控制连接推断视频路径。用 `node modules/pa-remote/bin/pa-mobile-status.ts --data-dir run/data --hours 48` 查每台设备文件数与已确认字节。避免记录密钥、媒体、IP、文件名或通知原文。
- 数据流一直停在 relay 时检查双方是否允许 v2、主机二进制版本，以及 UDP 和官方 Relay 是否可达。确认一次聊天对应一个 accepted，检查 iroh-direct.interactive 增量。文件等待时先查计费、中继、扩展后台授权。409 检查原件或另一个写入者，410 重新选择源文件，413 检查目的地限制，429 等待配额，507 清理接收端空间。4401 重新配对，4409 检查同设备旧连接，4426 核对版本。

## 媒体

- `media.open` 按 `sessionId` 注册。语音要求一次性 `voiceTicket`，浏览器要求 `taskId` 和 `windowId`。`media.opened` 表示已受理。通话等待上游 `state.connection=live`，浏览器等待手机解码首帧。
- `media.control`、`media.event`、`media.input` 和 `media.close` 走 Hub 有序流。输入附带租约令牌，重连时跳过未确认手势。失去传输后撤销浏览器控制，重新观看需重新接管。
- 主连接的音频数据报格式为一字节 ID 长度、UTF-8 会话 ID、四字节大端序号和 20 ms 单声道 Opus。手机由共享 Rust 核心转为 48 kHz PCM16LE。主机在 Rust 内将上行解码到 16 kHz，按 pa-voice 协商的采样率编码下行。丢包时手机最多补偿两帧。
- [iroh-live](https://github.com/n0-computer/iroh-live/tree/f17a5d50fafec228ebb314f502af4d5b0af850ee) 的 MoQ 适配器使用专用 ALPN，主机只接受同一临时端点身份。`pa/browser` 下的 `avc/annexb` 轨每个 IDR 开新组。每个画面带关键帧标记和长度前缀会话 ID，端侧按 ID 隔离。
- 桌面 `POST /pa-remote/hub/probe` 或 pa-ui 的诊断按钮触发 `media.probe`，等待手机 `media.pong`。结果只测控制往返。确认媒体交付应同时查看实际音频、画面与字节增量。

## Cordis 服务

通过 `ctx.paHubExtensions` 注册精确设备、包名和方法。业务插件负责鉴权范围、输入输出 schema 与敏感操作审批。不要提供通用 shell 或任意 HTTP 代理。

```ts
const route = {device: pairedDeviceId, app: "dev.paopen.example", method: "demo"};
ctx.effect(() => ctx.paHubExtensions.register(route, {
  accepts: x => !!x && typeof x === "object" && "sample" in x,
  returns: x => !!x && typeof x === "object",
  async run(x, {signal}) { signal.throwIfAborted(); return x; }
}));
const result = await ctx.paHubExtensions.call(route, {x: 42}, 15000);
```

手机服务注册后首次轮询完成前，反向调用返回 unavailable。手机服务活跃时按 3 秒轮询，15 秒注册租约，反向调用最长 30 秒。一次只认领一次。失去响应时返回 outcome_unknown。扩展请求按设备配对、应用、授权代次与请求 ID 隔离，正向结果缓存 60 秒，主机重启会清空。事件走 `derived.extension.<包名>`，不捎带新的手机命令。OpenRayneo 适配器为 `dev.paopen.pa_mobile.openrayneo` 的 `notify`，参数为 title、text、tier（1–3）。手机前台、已配对眼镜应用且手动启用后每 4 秒取件，queued 仅表示眼镜应用入队。
