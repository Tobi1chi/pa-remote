---
name: phone-rules
description: 在手机上过滤和去重通知。适用于某个应用刷屏、同一条通知反复上报，或要新建、修改手机本地通知规则时。
---

# 手机通知规则

规则在手机上运行，被挡下的通知不会上报，也不花 token。你之后也看不到它，所以只挡用户说过不想看的，或内容完全重复的。

## 步骤

1. `pa watch '{"action":"list"}'` 查手机上已有的规则，再用 `pa watch '{"action":"read","id":"规则 ID"}'` 读出全文。有多台手机时都带上 `node`。
2. 已有规则在上报同一类事件时，改那一条。另建一条没用，任何一条规则放行都会上报。
3. `deploy` 会整条覆盖。沿用原来的 ID，把原有的条件、动作和权限都带上，再加新的部分。
4. 返回 `pending` 表示手机还没取走，用 `pa node list '{"action":"result","commandId":"…"}'` 查结果，不要重复下发。
5. 等目标应用再来几条通知，用 `pa watch '{"action":"logs","id":"规则 ID"}'` 看有没有 error。
6. 用一句话告诉用户现在少报哪些。改错了用 `rollback` 退回上一版。想停用就用 `disable`，`remove` 会连上一版一起删掉。

## 去重模板

同一条通知的标题和正文都没变，就不再上报。没有现成的更新规则时可直接部署，有就把 `code` 合并进去。

```bash
pa watch <<'JSON'
{"action":"deploy","id":"notice-updated","automation":{"trigger":{"type":"event","event":"notification.updated"},"condition":{"type":"js","code":"try { const text = (args.title || '') + '\\n' + (args.text || ''); let a = 0xdeadbeef, b = 0x41c6ce57; for (let i = 0; i < text.length; i++) { const c = text.charCodeAt(i); a = Math.imul(a ^ c, 2654435761); b = Math.imul(b ^ c, 1597334677); } const mark = text.length + '.' + (a >>> 0) + '.' + (b >>> 0); const seen = await storage.get('seen') || {}; if (seen[args.key] === mark) return false; delete seen[args.key]; seen[args.key] = mark; for (const k of Object.keys(seen).slice(0, -100)) delete seen[k]; await storage.set('seen', seen); } catch (e) { console.error('dedupe', String(e)); } return true;"},"actions":[{"type":"sense.report"}],"mode":"queued"},"permissions":["phone.notifications","script","storage","report"]}
JSON
```

- **屏蔽某类通知**：写在 `try` 前面，例如 `if (args.app === 'org.example.vpn' && /↑.*↓/.test(args.text || '')) return false;`。
- **只有数字在跳**：去重挡不住网速、进度这类文字。确认某个应用的数字不重要后，在算 `mark` 之前把数字抹掉再比较，即把 `const text` 改成 `let text`，后面加 `if (args.app === '应用包名') text = text.replace(/[0-9]+/g, '#');`。验证码、价格、聊天和行程不要这样做。

条件里可用 `args.app`（包名）、`args.title`、`args.text`、`args.key`（同一条通知不变）、`args.at` 和 `args.clearable`。返回 `true` 才上报。

## 容易踩的坑

- 去重只用于 `notification.updated`。`notification.posted` 是新通知，两条内容相同的新消息要分别上报。
- 用到 `storage` 就要在 `permissions` 里声明。漏了的话去重不起作用，日志里会有 `dedupe` 错误。手机上没授权的能力只能由用户在手机里打开。
- 条件抛出异常时，那条通知会丢。自己写的逻辑也要放进 `try`，出错时 `return true`。
- `mode` 用 `queued`。默认的 `single` 会丢掉处理期间到来的通知。
- 每条规则的 `storage` 各自独立。更新规则第一次见到某条通知时，会放行一次。
- Android 会把部分通知的正文换成统一的占位文字，不同内容看起来就一样，会被当成重复。行程请读 `phone.live_activities`，不要靠通知正文。
