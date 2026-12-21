import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, renameSync } from "node:fs";
import { join, resolve } from "node:path";

// Keep the helper next to the Go binary, including isolated check builds.
const cwd = resolve(import.meta.dirname, "../iroh");
const out = process.argv[2] ? resolve(process.argv[2]) : import.meta.dirname;
const release = process.env.PA_IROH_RELEASE === "1";
const exe = process.platform === "win32" ? "pa-iroh.exe" : "pa-iroh";
const target = resolve(cwd, process.env.CARGO_TARGET_DIR || "target");
execFileSync("cargo", ["build", "--locked", "--bin", "pa-iroh", "--target-dir", target, ...(release ? ["--release"] : [])],
  { cwd, stdio: "inherit" });
mkdirSync(out, { recursive: true });
const temp = join(out, `.${exe}.${process.pid}`);
copyFileSync(join(target, release ? "release" : "debug", exe),temp);
renameSync(temp,join(out,exe));
