import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { Context } from "@deepseek-ai/cordis";
import { installPhoneRules } from "../src/dsh/skill.ts";

const file = new URL("../skills/phone-rules/SKILL.md", import.meta.url);
const [, block] = /<<'JSON'\r?\n([\s\S]+?)\r?\nJSON/.exec(readFileSync(file, "utf8")) ?? [];
const rule = JSON.parse(block);
const code: string = rule.automation.condition.code;

// Runs a condition as the phone does: an async body with flat args, per-rule storage and JSON values.
function phone(body = code, allowed = true) {
  const kv = new Map<string, string>(), errors: unknown[][] = [];
  const check = () => { if (!allowed) throw new Error("permission_denied: storage"); };
  const storage = {
    async get(key: string) { check(); return JSON.parse(kv.get(key) ?? "null"); },
    async set(key: string, value: unknown) { check(); kv.set(key, JSON.stringify(value)); },
  };
  const run = Object.getPrototypeOf(async () => {}).constructor("args", "storage", "console", body);
  return {
    errors, kv,
    pass: (key: string, text: string, title = "标题", app = "org.example.demo"): Promise<boolean> =>
      run({ key, app, title, text }, storage, { error: (...line: unknown[]) => errors.push(line) }),
  };
}

test("the skill's dedupe template reports every change and no repeat", async () => {
  const p = phone(), passed: boolean[] = [];
  for (const [key, text, title] of [["1", "甲"], ["1", "甲"], ["1", "乙"], ["1", "甲"], ["1", "甲", "新标题"], ["2", "甲"], ["2", "甲"]])
    passed.push(await p.pass(key, text, title));
  assert.deepEqual(passed, [true, false, true, true, true, true, false]);
  assert.deepEqual(p.errors, []);
});

test("the template keeps a hundred notifications and never drops one when storage fails", async () => {
  const p = phone();
  for (let i = 0; i < 150; i++) assert.equal(await p.pass(String(i), "同样的文字"), true);
  assert.equal(Object.keys(JSON.parse(p.kv.get("seen") ?? "{}")).length, 100);
  const denied = phone(code, false);
  for (let i = 0; i < 3; i++) assert.equal(await denied.pass("1", "同样的文字"), true);
  assert.equal(denied.errors[0][0], "dedupe");
});

test("the documented filter and number variants fit the template", async () => {
  const md = readFileSync(file, "utf8");
  const [, filter] = /例如 `(if .+? return false;)`/.exec(md) ?? [];
  const blocked = phone(filter + " " + code);
  assert.equal(await blocked.pass("1", "↑ 1 KB/s ↓ 2 KB/s", "", "org.example.vpn"), false);
  assert.equal(await blocked.pass("1", "↑ 1 KB/s ↓ 2 KB/s"), true);
  const [, digits] = /加 `(if .+?;)`/.exec(md) ?? [];
  const body = code.replace("const text", "let text").replace(" let a =", () => " " + digits.replace("应用包名", "org.example.demo") + " let a =");
  assert.notEqual(body, code);
  const masked = phone(body);
  assert.deepEqual([await masked.pass("1", "已下载 10%"), await masked.pass("1", "已下载 95%"), await masked.pass("1", "下载完成")], [true, false, true]);
  assert.deepEqual([await masked.pass("2", "第 1 页", "", "other"), await masked.pass("2", "第 2 页", "", "other")], [true, true]);
});

test("the template declares what it uses and the plugin registers the skill", async () => {
  assert.equal(rule.automation.trigger.event, "notification.updated");
  assert.equal(rule.automation.mode, "queued");
  assert.deepEqual([...rule.permissions].sort(), ["phone.notifications", "report", "script", "storage"]);
  const skills: { name: string; description: string; content: string; source: string }[] = [];
  const child = { get: () => ({ register: (skill: typeof skills[number]) => { skills.push(skill); return () => {}; } }) };
  await installPhoneRules({ inject: (_: string[], start: (scope: typeof child) => void) => start(child) } as unknown as Context);
  assert.equal(skills.length, 1);
  assert.equal(skills[0].name, "phone-rules");
  assert.equal(skills[0].source, "bundled");
  assert.match(skills[0].description, /通知/);
  assert.match(skills[0].content, /^# 手机通知规则/);
});
