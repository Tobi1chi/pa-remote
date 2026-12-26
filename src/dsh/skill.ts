import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import type { Context } from "@deepseek-ai/cordis";

interface SkillsLike {
  register(skill: {
    name: string; description: string; source: string; provider: string; path: string; content: string;
    resourceBase: { kind: "directory"; path: string };
  }): () => void;
}

// Phone rules only make sense with a paired phone, so the guide ships, loads and
// unloads with this plugin.
export async function installPhoneRules(ctx: Context): Promise<void> {
  const file = new URL("../../skills/phone-rules/SKILL.md", import.meta.url);
  const [, head, body] = /^---\r?\n([\s\S]*?)\r?\n---\r?\n([\s\S]*)$/.exec(await readFile(file, "utf8")) ?? [];
  const field = (name: string) => new RegExp(`^${name}: (.+)$`, "m").exec(head ?? "")?.[1].trim();
  const name = field("name"), description = field("description");
  if (!name || !description) throw new Error("phone-rules skill has no name or description");
  ctx.inject(["skills"], child => {
    (child.get("skills") as SkillsLike).register({
      name, description, content: body.trim(), source: "bundled", provider: "pa-remote", path: fileURLToPath(file),
      resourceBase: { kind: "directory", path: fileURLToPath(new URL(".", file)) },
    });
  });
}
