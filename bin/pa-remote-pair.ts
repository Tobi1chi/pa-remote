#!/usr/bin/env node
import { parseArgs } from "node:util";
import { PaRemoteService, resolveConfig } from "../src/core/index.ts";

const usage = `用法
  pa-remote-pair [--data-dir PA目录] [--lan-url https://192.168.x.x:8790] [--relay-url https://...]
  pa-remote-pair list                   列出已配对手机
  pa-remote-pair revoke <设备ID>        解除配对并通知 sidecar 清理通道
  pa-remote-pair status                 查看本地状态与局域网候选地址`;

async function main(): Promise<number> {
  const parse = () => parseArgs({
      options: {
        "data-dir": { type: "string" },
        "lan-url": { type: "string" },
        "relay-url": { type: "string" },
        help: { type: "boolean", short: "h" },
      },
      allowPositionals: true,
    });
  let parsed: ReturnType<typeof parse>;
  try {
    parsed = parse();
  } catch {
    console.error(usage);
    return 1;
  }
  const { values, positionals } = parsed;
  if (values.help) {
    console.log(usage);
    return 0;
  }
  const [command = "pair", ...args] = positionals;
  const config = resolveConfig({
    dataDir: values["data-dir"],
    relayUrl: values["relay-url"],
  });
  const service = new PaRemoteService({ config });

  switch (command) {
    case "pair": {
      const result = await service.createPairSession({
        lanUrl: values["lan-url"],
        includeTerminalQr: true,
      });
      const mins = Math.round(result.ttlMs / 60_000);
      console.log(`配对码：${result.code}（${mins} 分钟内有效，仅限使用一次，到期 ${new Date(result.expiresAt).toLocaleTimeString()}）`);
      if (result.fingerprint) console.log(`主机公钥指纹：${result.fingerprint}`);
      if (result.lanUrl) console.log(`局域网地址：${result.lanUrl}`);
      if (result.relayUrl) console.log(`零知识中继：${result.relayUrl}`);
      if (result.qrTerminal) {
        console.log("\n用 pa-mobile 扫描下方二维码：\n");
        console.log(result.qrTerminal);
      }
      console.log(`\n配对链接：${result.pairUrl}`);
      return 0;
    }
    case "list": {
      const devices = service.listDevices();
      if (!devices.length) {
        console.log("还没有配对的手机。");
        return 0;
      }
      for (const d of devices) {
        const seen = d.lastSeen ? new Date(d.lastSeen).toLocaleString() : "从未连接";
        console.log(`${d.id}  ${d.name}  (${d.platform})  最近连接 ${seen}`);
      }
      return 0;
    }
    case "revoke": {
      if (args.length !== 1) {
        console.error(usage);
        return 1;
      }
      const { removed } = await service.revokeDevice(args[0]);
      if (!removed) {
        console.error("找不到这台手机。");
        return 1;
      }
      console.log("已解除配对。");
      return 0;
    }
    case "status": {
      console.log(JSON.stringify(await service.status(), null, 2));
      return 0;
    }
    default:
      console.error(usage);
      return 1;
  }
}

process.exitCode = await main();
