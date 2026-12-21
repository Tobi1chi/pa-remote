# Hub v2 运行与接入

## 上线与回退

配套发布 pa-imgateway/app、pa-remote 的 TS 与同一源码编译的 Go sidecar，然后升级手机。保留 app.sqlite、配对目录、收件箱和未完成的 .part。先给主机进程设 `PA_REMOTE_HUB=设备ID`，多个 ID 用英文逗号隔开。重启后只允许名单内的设备升级。`0` 关闭，`1` 或未设置允许全部支持的设备。手机「设置 → 文件传输 → 统一通信 Hub」可以独立回退。切开关会重连，请在通话结束后操作。旧版仍用原配对发消息。正在排队的文件等待两端重新支持 v2，再从已确认位置继续。无需重置设备。

主机收件箱默认位于 app 状态目录的 `inbox/device.inbox`。设置 `PA_HUB_INBOX` 时以该目录为根，其下仍按目的地区分。文件名采用主机 UUID 和经过清理的展示名。普通收件不进入 PA 对话，不触发分析。聊天使用 `pa.chat`，复用原附件表、设备归属和保留策略。收件箱已提交文件由用户管理。上传进度和回执在 app.sqlite 的 `hub_transfer`。默认未完成记录闲置 24 小时后由维护任务清理，完成记录保留 30 天。不要单独清空索引再恢复上传。

## 线协议与排障

- 设备完成现有 Noise IK 和登录，收到 welcome 后发 `{"t":"hub.open"}`。主机接受后回 `{"t":"hub.ready","id":"<随机会话>","epoch":1,"ack":0}`。旧端继续用 v1。v2 只改变传输层，原聊天帧仍用 v1。
- WSS 上通过 `rtc.ice_servers`、`rtc.offer`（kind 为 hub）、`rtc.answer`、`rtc.ice` 交换信令。数据 PC 使用 STUN 和可靠有序的 `pa-hub-v2`。新路径独立认证。手机发 `{"t":"hub.attach","id":"<原会话>","epoch":1,"ack":7}`。主机校验配对公钥、会话及代次后发下一代 ready，手机确认后旧路径退出。候选提前断开时旧路径可以用 `hub.recover` 查询未确认的切换。`hub.reset` 触发重建。`hub.end` 显式退出。意外断连的保留窗口为 60 秒。
- Noise 内部帧最大 16000 字节。第 0 字节为 2，第 1 字节为末片标志，后接两个大端 uint64，分别表示序号和连续接收确认。序号从 1 开始，0 为纯 ACK。`02 01 0000000000000001 0000000000000000` 后可接 UTF-8 `{"t":"ping"}`。同一消息各片同号。带正文时移除 bodyB64，单行 JSON 后接 0x0a 和原始字节。单条逻辑消息最多 8 MiB，未确认窗口 12 MiB。Worker 外层沿用 blob。控制、交互、事件、批量流分别计数，共用有序通道。语音和浏览器有独立的媒体 PC。
- 传输 ACK 仅用于会话重放。手机按原 clientId、seq 及业务 ACK 管理消息。切路时失效的扩展请求占位为 `hub.skip`，调用方按原请求 ID 查结果。文件恢复以落盘进度为准。
- 上传以 Bearer 和已绑定设备请求 `POST /pa-app/files/hub/<requestId>`，头为 X-File-Name（百分号编码）、Content-Type、X-File-Size 和 X-File-Destination。响应 `{"id":"<引用>","state":"open","offset":0,"size":123,"block":262144}`。PUT 同一路径附 X-File-Offset 和至多 256 KiB 正文。每块落盘后确认，重复 POST 查询。只有 committed 可引用。DELETE 取消未完成项，已提交项返回完成凭证。下载 `GET /pa-app/files/<引用>`，按 Range 读取，校验 206 与 Content-Range。主机归属以已认证设备、配对代次、请求 ID 为准。聊天默认 50 MiB，收件箱单文件 1 GiB，每设备最多 32 个未完成项和 2 GiB 未传量。
- `paRemote.status().hub` 提供设备、path、epoch、rx/tx、pendingBytes、bytes 和 ice。`hub.status` 只回本会话候选类型。传输页面显示主机看到的 ICE 对，TURN 会明确标记。无候选时按未知处理。用 `node modules/pa-remote/bin/pa-mobile-status.ts --data-dir run/data --hours 48` 查每台设备文件数与已确认字节。避免记录密钥、SDP、IP、文件名或通知原文。
- 数据流一直停在 relay 时检查双方是否允许 v2、STUN 和 UDP。确认一次聊天对应一个 accepted，检查 rtc-direct.interactive 增量。文件等待时先查计费、中继、扩展后台授权。409 检查原件或另一个写入者，410 重新选择源文件，413 检查目的地限制，429 等待配额，507 清理接收端空间。4401 重新配对，4409 检查同设备旧连接，4426 核对版本。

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
